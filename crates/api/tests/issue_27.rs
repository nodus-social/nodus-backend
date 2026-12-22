//! Issue #27: quarantined statuses and locally suspended accounts must not stay readable
//! on direct status, ActivityPub, library, or media endpoints.

mod support;

use std::path::PathBuf;
use std::sync::Arc;

use axum::body::Body;
use axum::http::{Request, StatusCode};
use axum::Router;
use http_body_util::BodyExt;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use sqlx::PgPool;
use tower::ServiceExt;

use nodus_server_core::Id;
use nodus_server_media::serve::Serving;
use nodus_server_store::accounts;

use support::{create_account, create_status, create_token, run_db_test, send, send_anon};

async fn username_of(pool: &PgPool, id: &str) -> String {
    sqlx::query_scalar("SELECT username::text FROM account WHERE id = $1")
        .bind(id)
        .fetch_one(pool)
        .await
        .expect("username")
}

async fn identify(pool: &PgPool, id: &str, username: &str) {
    let uri = format!("https://social.test/users/{username}");
    accounts::set_actor_identity(
        pool,
        id,
        &uri,
        "public-key",
        "private-key",
        &format!("{uri}/inbox"),
        Some("https://social.test/inbox"),
    )
    .await
    .expect("actor identity");
}

async fn suspend(pool: &PgPool, id: &str) {
    sqlx::query("UPDATE account SET suspended_at = now() WHERE id = $1")
        .bind(id)
        .execute(pool)
        .await
        .expect("suspend account");
}

async fn quarantine_status(pool: &PgPool, id: &str) {
    sqlx::query("UPDATE status SET quarantined_at = now() WHERE id = $1")
        .bind(id)
        .execute(pool)
        .await
        .expect("quarantine status");
}

async fn create_library(app: &Router, token: &str, slug: &str) -> String {
    let (status, body) = send(
        app,
        token,
        "POST",
        "/api/v1/libraries",
        Some(json!({
            "slug": slug,
            "name": "Shelf",
            "summary": "",
            "visibility": "public",
            "format": "epub",
        })),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "create library: {body}");
    serde_json::from_str::<Value>(&body).expect("library json")["id"]
        .as_str()
        .expect("library id")
        .to_owned()
}

async fn add_items(app: &Router, token: &str, library_id: &str, ids: &[String]) {
    let (status, body) = send(
        app,
        token,
        "POST",
        &format!("/api/v1/libraries/{library_id}/items"),
        Some(json!({ "status_ids": ids })),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "add items: {body}");
}

fn media_root() -> PathBuf {
    let root = std::env::temp_dir().join(format!("nodus-issue-27-{}", Id::new()));
    std::fs::create_dir_all(root.join("variants")).expect("create media dirs");
    root
}

fn media_router(pool: &PgPool, root: &PathBuf) -> Router {
    let serving = Arc::new(Serving::new(
        pool.clone(),
        root.clone(),
        root.join("variants"),
        "test-node".to_owned(),
        None,
    ));
    serving.router()
}

async fn seed_media(pool: &PgPool, root: &PathBuf, account: &str, bytes: &[u8]) -> String {
    let digest = format!("{:x}", Sha256::digest(bytes));
    tokio::fs::write(root.join(&digest), bytes)
        .await
        .expect("write original");
    let id = Id::new().to_string();
    sqlx::query(
        "INSERT INTO media_attachment (id, account_id, digest, content_type, size) \
         VALUES ($1, $2, $3, 'image/png', $4)",
    )
    .bind(&id)
    .bind(account)
    .bind(&digest)
    .bind(i64::try_from(bytes.len()).expect("fits"))
    .execute(pool)
    .await
    .expect("insert attachment");
    id
}

async fn get_media(app: &Router, uri: &str) -> (StatusCode, Vec<u8>) {
    let request = Request::builder()
        .method("GET")
        .uri(uri)
        .body(Body::empty())
        .expect("request");
    let response = app.clone().oneshot(request).await.expect("response");
    let status = response.status();
    let bytes = response
        .into_body()
        .collect()
        .await
        .expect("body")
        .to_bytes();
    (status, bytes.to_vec())
}

#[tokio::test]
async fn quarantined_and_suspended_statuses_are_hidden_from_direct_and_activitypub_routes() {
    run_db_test(|store, app| async move {
        let pool = store.pool();
        let author = create_account(pool, "issue27_author").await;
        let username = username_of(pool, &author).await;
        identify(pool, &author, &username).await;

        let quarantined = create_status(pool, &author, "hidden soon", "public", &[], &[]).await;
        let suspended =
            create_status(pool, &author, "hidden with author", "public", &[], &[]).await;

        let (status, body) =
            send_anon(&app, "GET", &format!("/api/v1/statuses/{quarantined}")).await;
        assert_eq!(status, StatusCode::OK, "baseline direct status: {body}");
        let (status, body) = send_anon(&app, "GET", &format!("/statuses/{quarantined}")).await;
        assert_eq!(
            status,
            StatusCode::OK,
            "baseline ActivityPub status: {body}"
        );

        quarantine_status(pool, &quarantined).await;
        for path in [
            format!("/api/v1/statuses/{quarantined}"),
            format!("/api/v1/statuses/{quarantined}/context"),
            format!("/statuses/{quarantined}"),
        ] {
            let (status, body) = send_anon(&app, "GET", &path).await;
            assert_eq!(status, StatusCode::NOT_FOUND, "{path}: {body}");
        }

        suspend(pool, &author).await;
        for path in [
            format!("/api/v1/statuses/{suspended}"),
            format!("/statuses/{suspended}"),
        ] {
            let (status, body) = send_anon(&app, "GET", &path).await;
            assert_eq!(status, StatusCode::NOT_FOUND, "{path}: {body}");
        }
    })
    .await;
}

#[tokio::test]
async fn suspended_accounts_are_hidden_from_activitypub_and_public_libraries() {
    run_db_test(|store, app| async move {
        let pool = store.pool();
        let owner = create_account(pool, "issue27_library").await;
        let username = username_of(pool, &owner).await;
        identify(pool, &owner, &username).await;
        let token = create_token(pool, &owner, &["read", "write"]).await;
        let library_id = create_library(&app, &token, "shelf").await;
        let live = create_status(pool, &owner, "live", "public", &[], &[]).await;
        let hidden = create_status(pool, &owner, "hidden", "public", &[], &[]).await;
        add_items(&app, &token, &library_id, &[live.clone(), hidden.clone()]).await;

        let collection_path = format!("/users/{username}/libraries/shelf");
        let (status, body) = send_anon(&app, "GET", &collection_path).await;
        assert_eq!(
            status,
            StatusCode::OK,
            "baseline ActivityPub library: {body}"
        );
        assert_eq!(
            serde_json::from_str::<Value>(&body).expect("library json")["totalItems"],
            2
        );

        quarantine_status(pool, &hidden).await;
        let (status, body) = send_anon(&app, "GET", &collection_path).await;
        assert_eq!(
            status,
            StatusCode::OK,
            "ActivityPub library after quarantine: {body}"
        );
        assert_eq!(
            serde_json::from_str::<Value>(&body).expect("library json")["totalItems"],
            1
        );
        let (status, body) = send_anon(&app, "GET", &format!("{collection_path}?page=true")).await;
        assert_eq!(status, StatusCode::OK, "ActivityPub library page: {body}");
        let page: Value = serde_json::from_str(&body).expect("library page json");
        assert!(
            page["orderedItems"].as_array().is_some_and(|items| {
                items.len() == 1 && items[0].as_str().is_some_and(|uri| uri.ends_with(&live))
            }),
            "the quarantined status leaked: {page}"
        );

        suspend(pool, &owner).await;
        for path in [
            format!("/users/{username}"),
            format!("/users/{username}/outbox?page=true"),
            collection_path.clone(),
            format!("/api/v1/accounts/{owner}/libraries"),
            format!("/api/v1/accounts/{owner}/libraries/shelf"),
            format!("/api/v1/accounts/{owner}/libraries/shelf/items"),
        ] {
            let (status, body) = send_anon(&app, "GET", &path).await;
            assert_eq!(status, StatusCode::NOT_FOUND, "{path}: {body}");
        }
    })
    .await;
}

#[tokio::test]
async fn media_endpoints_hide_quarantined_attachments_and_suspended_accounts() {
    run_db_test(|store, _app| async move {
        let pool = store.pool();
        let root = media_root();
        let media = media_router(pool, &root);
        let author = create_account(pool, "issue27_media").await;
        let suspended_author = create_account(pool, "issue27_media_suspended").await;

        let quarantined = seed_media(pool, &root, &author, b"quarantined bytes").await;
        let released = seed_media(pool, &root, &author, b"released bytes").await;
        let suspended = seed_media(pool, &root, &suspended_author, b"suspended bytes").await;

        let (status, body) = get_media(&media, &format!("/media/{quarantined}")).await;
        assert_eq!(status, StatusCode::OK, "baseline media");
        assert_eq!(body, b"quarantined bytes");

        sqlx::query("UPDATE media_attachment SET quarantine_state = 'quarantined' WHERE id = $1")
            .bind(&quarantined)
            .execute(pool)
            .await
            .expect("quarantine attachment");
        sqlx::query("UPDATE media_attachment SET quarantine_state = 'released' WHERE id = $1")
            .bind(&released)
            .execute(pool)
            .await
            .expect("release attachment");
        suspend(pool, &suspended_author).await;

        for path in [
            format!("/media/{quarantined}"),
            format!("/media/{quarantined}/preview"),
            format!("/media/{suspended}"),
            format!("/media/{suspended}/preview"),
        ] {
            let (status, body) = get_media(&media, &path).await;
            assert_eq!(
                status,
                StatusCode::NOT_FOUND,
                "{path}: {}",
                String::from_utf8_lossy(&body)
            );
        }
        let (status, body) = get_media(&media, &format!("/media/{released}")).await;
        assert_eq!(
            status,
            StatusCode::OK,
            "a released attachment is served again"
        );
        assert_eq!(body, b"released bytes");
    })
    .await;
}
