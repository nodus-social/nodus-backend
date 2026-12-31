//! The internal allowlist route the public image proxy asks before fetching a remote URL.
//!
//! It is unauthenticated because the proxy is public, but it answers only a stored-URL
//! boolean: `204` when the exact URL is referenced by the database, `404` otherwise, and
//! `400` for a missing, non-`https`, or over-long URL.

mod support;

use axum::body::Body;
use axum::http::{Request, StatusCode};
use http_body_util::BodyExt;
use tower::ServiceExt;

use nodus_server_api::{router, AppState, InstanceConfig};
use nodus_server_store::Store;
use serde_json::Value;

use support::{json_of, run_db_test, send_anon};

const ROUTE: &str = "/api/v1/nodus/media/referenced";

fn encode(value: &str) -> String {
    use std::fmt::Write as _;

    let mut encoded = String::with_capacity(value.len());
    for byte in value.bytes() {
        match byte {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => {
                encoded.push(char::from(byte));
            }
            _ => {
                let _ = write!(encoded, "%{byte:02X}");
            }
        }
    }
    encoded
}

fn referenced_path(url: &str) -> String {
    format!("{ROUTE}?url={}", encode(url))
}

fn inline_state() -> AppState {
    let store = Store::connect_lazy("postgres://nodus:nodus@127.0.0.1:1/nodus", 1);
    AppState::new(
        store,
        InstanceConfig {
            domain: "social.test".to_owned(),
            base_url: "https://social.test".to_owned(),
            title: "Nodus test".to_owned(),
            description: "A test instance".to_owned(),
            contact_email: None,
            api_version: "4.3.0".to_owned(),
            version: "0.1.0".to_owned(),
            registrations_open: false,
        },
    )
}

async fn get(app: &axum::Router, path: &str) -> (StatusCode, String) {
    let request = Request::builder()
        .uri(path)
        .body(Body::empty())
        .expect("request");
    let response = app.clone().oneshot(request).await.expect("response");
    let status = response.status();
    let body = response
        .into_body()
        .collect()
        .await
        .expect("body")
        .to_bytes();
    (status, String::from_utf8_lossy(&body).into_owned())
}

#[tokio::test]
async fn a_stored_media_url_answers_204_and_an_unstored_one_404() {
    run_db_test(|store, app| async move {
        let pool = store.pool().clone();
        let referenced = "https://cdn.files.test/emoji/blob.png";
        sqlx::query("INSERT INTO custom_emoji (shortcode, host, url) VALUES ('blob', '', $1)")
            .bind(referenced)
            .execute(&pool)
            .await
            .expect("insert custom emoji");

        let (status, body) = send_anon(&app, "GET", &referenced_path(referenced)).await;
        assert_eq!(status, StatusCode::NO_CONTENT, "body was {body}");
        assert!(body.is_empty(), "a 204 carries no body: {body}");

        let missing = "https://cdn.files.test/never/referenced.png";
        let (status, body) = send_anon(&app, "GET", &referenced_path(missing)).await;
        assert_eq!(status, StatusCode::NOT_FOUND, "body was {body}");
        let error = json_of(&body);
        assert_eq!(
            error["error"],
            Value::String("media URL is not referenced".to_owned()),
            "body was {body}"
        );

        // A URL exactly at the 2048-byte limit is accepted by validation and reaches the
        // allowlist lookup, where an unreferenced value is still a 404 rather than a 400.
        let base = "https://files.test/";
        let at_limit = format!("{base}{}", "a".repeat(2048 - base.len()));
        let (status, body) = send_anon(&app, "GET", &referenced_path(&at_limit)).await;
        assert_eq!(status, StatusCode::NOT_FOUND, "body was {body}");
    })
    .await;
}

#[tokio::test]
async fn malformed_and_overlong_urls_are_rejected_before_any_database_read() {
    let app = router(inline_state());
    for path in [
        ROUTE.to_owned(),
        format!("{ROUTE}?url="),
        format!("{ROUTE}?url=not-a-url"),
        format!("{ROUTE}?url=http%3A%2F%2Ffiles.test%2Fa.png"),
        format!("{ROUTE}?url=ftp%3A%2F%2Ffiles.test%2Fa.png"),
        format!("{ROUTE}?url=%2Fmedia%2Flocal.png"),
    ] {
        let (status, body) = get(&app, &path).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "path={path} body={body}");
    }

    let base = "https://files.test/";
    let over_limit = format!("{base}{}", "a".repeat(2048 - base.len() + 1));
    let (status, body) = get(&app, &referenced_path(&over_limit)).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "body was {body}");
}
