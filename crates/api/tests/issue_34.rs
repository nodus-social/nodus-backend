//! Issue #34: bounded admin measures and enforced account media sensitivity.
//!
//! `/api/v1/admin/measures` accepted an explicit `start_at`/`end_at` span wider than
//! `MAX_SPAN_DAYS` and then derived a previous window arithmetically from it, while
//! `account.sensitized_at` recorded by `Action::Sensitive` was never read when a status
//! with media was rendered or published.

mod support;

use axum::http::StatusCode;
use axum::Router;
use chrono::Utc;
use serde_json::{json, Value};
use sqlx::PgPool;

use nodus_server_core::Id;
use nodus_server_store::accounts;
use nodus_server_store::media::{self, MediaRow};

use support::{create_account, create_token, json_of, run_db_test, send};

async fn staff_token(pool: &PgPool, label: &str, scopes: &[&str]) -> String {
    let staff = create_account(pool, label).await;
    accounts::set_staff_role(pool, &staff, "moderator")
        .await
        .expect("grant staff role");
    create_token(pool, &staff, scopes).await
}

async fn measures(app: &Router, token: &str, query: &str) -> (StatusCode, String) {
    send(
        app,
        token,
        "GET",
        &format!("/api/v1/admin/measures?{query}"),
        None,
    )
    .await
}

async fn attachable_media(pool: &PgPool, account_id: &str) -> String {
    let id = Id::new().to_string();
    media::insert(
        pool,
        &MediaRow {
            id: id.clone(),
            account_id: account_id.to_owned(),
            status_id: None,
            stored_object_id: None,
            digest: format!("issue34-{}", Id::new()),
            content_type: "image/png".to_owned(),
            size: 67,
            width: Some(1),
            height: Some(1),
            blurhash: None,
            description: "issue 34 media".to_owned(),
            sensitive: false,
            lossless: false,
            processing_state: "ready".to_owned(),
            processing_progress: 100,
            processing_error: None,
            original_pruned: false,
            remote: false,
            remote_url: None,
            content_hash: None,
            perceptual_hash: None,
            quarantine_state: "none".to_owned(),
            quarantine_set: None,
            created_at: Utc::now(),
        },
    )
    .await
    .expect("insert media row");
    id
}

async fn post_status(app: &Router, token: &str, text: &str, media_id: Option<&str>) -> Value {
    let body = match media_id {
        Some(media_id) => json!({ "status": text, "media_ids": [media_id] }),
        None => json!({ "status": text }),
    };
    let (status, body) = send(app, token, "POST", "/api/v1/statuses", Some(body)).await;
    assert_eq!(status, StatusCode::OK, "POST /api/v1/statuses: {body}");
    json_of(&body)
}

#[tokio::test(flavor = "multi_thread")]
async fn measures_refuses_an_oversized_explicit_span_and_bounds_the_keys() {
    run_db_test(|store, app| async move {
        let pool = store.pool();
        let token = staff_token(pool, "issue34-measures", &["admin:read"]).await;

        // The exact request from the issue: an explicit range thousands of years wide
        // must be refused before any previous-window arithmetic can overflow.
        let (status, body) = measures(&app, &token, "start_at=0001-01-01&end_at=9999-12-31").await;
        assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{body}");
        assert!(
            body.contains("366"),
            "the error should name the limit: {body}"
        );

        // A 366-day window is the allowed maximum; one more day is a 422.
        let (status, body) = measures(
            &app,
            &token,
            "start_at=2026-01-01&end_at=2027-01-01&keys=statuses",
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{body}");
        let (status, body) = measures(
            &app,
            &token,
            "start_at=2026-01-01&end_at=2027-01-02&keys=statuses",
        )
        .await;
        assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{body}");

        // Repeated keys collapse to one series instead of paying for two DB scans.
        let (status, body) = measures(
            &app,
            &token,
            "keys=statuses,statuses&start_at=2026-01-01&end_at=2026-01-02",
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{body}");
        assert_eq!(
            json_of(&body).as_array().map(Vec::len),
            Some(1),
            "duplicate keys must collapse: {body}"
        );

        // More distinct keys than the endpoint will serve is refused up front.
        let keys = (0..=20)
            .map(|index| format!("key{index}"))
            .collect::<Vec<_>>()
            .join(",");
        let (status, body) = measures(
            &app,
            &token,
            &format!("keys={keys}&start_at=2026-01-01&end_at=2026-01-02"),
        )
        .await;
        assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{body}");
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn sensitizing_an_account_marks_its_media_posts_sensitive() {
    run_db_test(|store, app| async move {
        let pool = store.pool();
        let author = create_account(pool, "issue34-author").await;
        let author_token = create_token(pool, &author, &["read", "write:statuses"]).await;
        let staff = staff_token(pool, "issue34-staff", &["admin:read", "admin:write"]).await;

        // A media post published before the moderation decision starts out ordinary.
        let first_media = attachable_media(pool, &author).await;
        let first = post_status(
            &app,
            &author_token,
            "picture before the mark",
            Some(&first_media),
        )
        .await;
        let first_id = first["id"].as_str().expect("status id").to_owned();
        assert_eq!(first["sensitive"], json!(false), "before: {first}");

        // Action::Sensitive through the admin action endpoint sets sensitized_at.
        let (status, body) = send(
            &app,
            &staff,
            "POST",
            &format!("/api/v1/admin/accounts/{author}/action"),
            Some(json!({ "type": "sensitive", "text": "media under a joke" })),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{body}");

        // The already-published media post is now rendered behind a warning.
        let (status, body) = send(
            &app,
            &author_token,
            "GET",
            &format!("/api/v1/statuses/{first_id}"),
            None,
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{body}");
        assert_eq!(
            json_of(&body)["sensitive"],
            json!(true),
            "existing media post: {body}"
        );

        // A new media post records the effective flag on the row itself, so the
        // decision also reaches clients that read the status directly.
        let second_media = attachable_media(pool, &author).await;
        let second = post_status(
            &app,
            &author_token,
            "picture after the mark",
            Some(&second_media),
        )
        .await;
        assert_eq!(second["sensitive"], json!(true), "new media post: {second}");
        let second_id = second["id"].as_str().expect("status id");
        let stored: bool = sqlx::query_scalar("SELECT sensitive FROM status WHERE id = $1")
            .bind(second_id)
            .fetch_one(pool)
            .await
            .expect("read stored sensitive flag");
        assert!(stored, "the status row must store the effective flag");

        // Text-only posts have no media to hide and stay as composed.
        let text_only = post_status(&app, &author_token, "words only", None).await;
        assert_eq!(
            text_only["sensitive"],
            json!(false),
            "text-only post: {text_only}"
        );

        // Clearing the action returns the pre-existing media post to its own flag.
        let (status, body) = send(
            &app,
            &staff,
            "POST",
            &format!("/api/v1/admin/accounts/{author}/action"),
            Some(json!({ "type": "unsensitive" })),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{body}");
        let (status, body) = send(
            &app,
            &author_token,
            "GET",
            &format!("/api/v1/statuses/{first_id}"),
            None,
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{body}");
        assert_eq!(
            json_of(&body)["sensitive"],
            json!(false),
            "after unsensitive: {body}"
        );
    })
    .await;
}
