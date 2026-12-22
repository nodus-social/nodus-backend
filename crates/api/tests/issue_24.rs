//! Issue 24: the Misskey and Nodus surfaces ask for the scope their Mastodon equivalent
//! asks for, and an open `/api/v1/streaming` connection stops when its token is revoked.
//!
//! The dialect routes reach the same rows as the Mastodon ones, so a token that may only
//! `push` or only read notifications must not post, follow, favourite, react, or read a
//! status through `/api/*` or `/api/v1/nodus/*`.

mod support;

use std::time::Duration;

use axum::body::Body;
use axum::http::{header, Request, StatusCode};
use axum::Router;
use http_body_util::BodyExt;
use serde_json::{json, Value};
use sha2::{Digest as _, Sha256};
use sqlx::PgPool;
use tower::ServiceExt;

use nodus_server_api::{root_router, AppState};
use nodus_server_store::account_blocks::{self, BlockOptions};
use nodus_server_store::accounts::{self, RemoteAccount};
use nodus_server_store::events;

use support::{
    create_account, create_status, create_token, expect_ok, instance_config, json_of, run_db_test,
    run_shared_db_test,
};

/// A Misskey call: JSON body, token in `i`, no `Authorization` header — exactly the shape a
/// Misskey client sends.
async fn misskey(app: &Router, uri: &str, body: &Value) -> (StatusCode, String) {
    let request = Request::builder()
        .method("POST")
        .uri(uri)
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::from(body.to_string()))
        .expect("request");
    let response = app.clone().oneshot(request).await.expect("router response");
    let status = response.status();
    let bytes = response
        .into_body()
        .collect()
        .await
        .expect("body")
        .to_bytes();
    (status, String::from_utf8_lossy(&bytes).into_owned())
}

/// The same body with the caller's token in `i`.
fn with_token(body: &Value, token: &str) -> Value {
    let mut body = body.clone();
    body["i"] = json!(token);
    body
}

#[tokio::test]
async fn misskey_routes_require_the_scope_their_mastodon_equivalent_asks_for() {
    run_db_test(|store, app| async move {
        let pool = store.pool().clone();
        let author = create_account(&pool, "misskey-author").await;
        let target = create_account(&pool, "misskey-target").await;
        let writer = create_token(&pool, &author, &["read", "write"]).await;
        let pusher = create_token(&pool, &author, &["push"]).await;

        // A note to point the per-note routes at, made through the Misskey API so its id is
        // the dialect id those routes expect.
        let (status, body) = misskey(
            &app,
            "/api/notes/create",
            &with_token(&json!({ "text": "a note to act on" }), &writer),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "a write token can post: {body}");
        let note = json_of(&body)["id"].as_str().expect("note id").to_owned();

        // `notes/delete` is last: the positive pass below deletes the note it names.
        let routes = [
            ("/api/i", json!({}), "read"),
            ("/api/i/notifications", json!({}), "read:notifications"),
            ("/api/notes/timeline", json!({}), "read"),
            (
                "/api/following/create",
                json!({ "userId": target }),
                "write:follows",
            ),
            (
                "/api/following/delete",
                json!({ "userId": target }),
                "write:follows",
            ),
            (
                "/api/notes/favorites/create",
                json!({ "noteId": note }),
                "write:favourites",
            ),
            (
                "/api/notes/favorites/delete",
                json!({ "noteId": note }),
                "write:favourites",
            ),
            (
                "/api/notes/reactions/create",
                json!({ "noteId": note, "reaction": "⭐" }),
                "write",
            ),
            (
                "/api/notes/reactions/delete",
                json!({ "noteId": note }),
                "write",
            ),
            (
                "/api/notes/create",
                json!({ "text": "hello" }),
                "write:statuses",
            ),
            (
                "/api/notes/delete",
                json!({ "noteId": note }),
                "write:statuses",
            ),
        ];

        for (uri, body, scope) in &routes {
            let (status, response) = misskey(&app, uri, &with_token(body, &pusher)).await;
            assert_eq!(
                status,
                StatusCode::FORBIDDEN,
                "{uri} with a push-only token answered {status}: {response}"
            );
            let named = format!("requires the {scope} scope");
            assert!(
                response.contains(&named),
                "{uri} must name the scope it wants ({named}): {response}"
            );
        }

        // The same routes are open to a token that does hold what they name.
        for (uri, body, _) in &routes {
            let (status, response) = misskey(&app, uri, &with_token(body, &writer)).await;
            expect_ok(status, &response, uri);
        }
    })
    .await;
}

#[tokio::test]
async fn a_granular_write_token_reaches_the_misskey_route_it_names() {
    run_db_test(|store, app| async move {
        let pool = store.pool().clone();
        let author = create_account(&pool, "misskey-granular").await;
        let target = create_account(&pool, "misskey-granular-target").await;
        let poster = create_token(&pool, &author, &["write:statuses"]).await;
        let favouriter = create_token(&pool, &author, &["write:favourites"]).await;
        let follower = create_token(&pool, &author, &["write:follows"]).await;

        let (status, body) = misskey(
            &app,
            "/api/notes/create",
            &with_token(&json!({ "text": "granular" }), &poster),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{body}");
        let note = json_of(&body)["id"].as_str().expect("note id").to_owned();

        let (status, body) = misskey(
            &app,
            "/api/notes/favorites/create",
            &with_token(&json!({ "noteId": note }), &favouriter),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{body}");

        let (status, body) = misskey(
            &app,
            "/api/following/create",
            &with_token(&json!({ "userId": target }), &follower),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{body}");

        // A token for one family does not reach a route of another.
        let (status, body) = misskey(
            &app,
            "/api/notes/favorites/create",
            &with_token(&json!({ "noteId": note }), &poster),
        )
        .await;
        assert_eq!(status, StatusCode::FORBIDDEN, "{body}");
    })
    .await;
}

/// The credential row a registration would have written, with the address unconfirmed.
async fn add_unconfirmed_credential(pool: &PgPool, account_id: &str, email: &str) {
    sqlx::query(
        "INSERT INTO account_credential (account_id, email, password_hash, confirmed_at) \
         VALUES ($1, $2, 'not-a-real-hash', NULL)",
    )
    .bind(account_id)
    .bind(email)
    .execute(pool)
    .await
    .expect("insert unconfirmed credential");
}

#[tokio::test]
async fn misskey_posting_and_following_need_a_confirmed_email() {
    run_shared_db_test(|store| async move {
        let app = root_router(
            AppState::new(store.clone(), instance_config()).with_require_email_confirmation(true),
        );
        let pool = store.pool();
        let account = create_account(pool, "misskey-unconfirmed").await;
        add_unconfirmed_credential(pool, &account, "misskey-unconfirmed@social.test").await;
        let token = create_token(pool, &account, &["write:statuses", "write:follows"]).await;
        let target = create_account(pool, "misskey-unconfirmed-target").await;

        let (status, body) = misskey(
            &app,
            "/api/notes/create",
            &with_token(&json!({ "text": "hello" }), &token),
        )
        .await;
        assert_eq!(status, StatusCode::FORBIDDEN, "{body}");
        assert!(body.to_lowercase().contains("confirm"), "{body}");

        let (status, body) = misskey(
            &app,
            "/api/following/create",
            &with_token(&json!({ "userId": target }), &token),
        )
        .await;
        assert_eq!(status, StatusCode::FORBIDDEN, "{body}");
        assert!(body.to_lowercase().contains("confirm"), "{body}");
    })
    .await;
}

#[tokio::test]
async fn nodus_sync_and_batch_refuse_a_token_without_a_read_scope() {
    run_db_test(|store, app| async move {
        let pool = store.pool().clone();
        let reader = create_account(&pool, "nodus-reader").await;
        let author = create_account(&pool, "nodus-author").await;
        let note = create_status(&pool, &author, "public note", "public", &[], &[]).await;
        let self_collection = format!("timeline:{reader}");
        events::append(
            &pool,
            &self_collection,
            "status",
            &json!({ "status_id": note }),
        )
        .await
        .expect("append an event to the reader's own collection");

        let status_call = json!([{ "id": "s", "method": "status", "params": { "id": note } }]);

        for scopes in [&["push"][..], &["read:notifications"][..], &["write"][..]] {
            let token = create_token(&pool, &reader, scopes).await;
            for (method, uri, body) in [
                (
                    "POST",
                    "/api/v1/nodus/batch".to_owned(),
                    Some(status_call.clone()),
                ),
                (
                    "GET",
                    format!("/api/v1/nodus/sync/root?collection={self_collection}"),
                    None,
                ),
                (
                    "POST",
                    "/api/v1/nodus/sync/diff".to_owned(),
                    Some(json!({ "collection": self_collection, "since": "0" })),
                ),
            ] {
                let (status, response) = support::send(&app, &token, method, &uri, body).await;
                assert_eq!(
                    status,
                    StatusCode::FORBIDDEN,
                    "{method} {uri} with {scopes:?} answered {status}: {response}"
                );
                assert!(
                    response.contains("requires the read:statuses scope"),
                    "{method} {uri}: {response}"
                );
            }
        }

        // A token that may read statuses reaches the status and timeline calls.
        let statuses = create_token(&pool, &reader, &["read:statuses"]).await;
        let (status, body) = support::send(
            &app,
            &statuses,
            "POST",
            "/api/v1/nodus/batch",
            Some(status_call),
        )
        .await;
        let response = json_of(&expect_ok(status, &body, "/api/v1/nodus/batch"));
        assert!(
            response["results"][0]["value"]["id"] == json!(note),
            "{response}"
        );

        let (status, body) = support::send(
            &app,
            &statuses,
            "GET",
            &format!("/api/v1/nodus/sync/root?collection={self_collection}"),
            None,
        )
        .await;
        let root = json_of(&expect_ok(status, &body, "/api/v1/nodus/sync/root"));
        let (status, body) = support::send(
            &app,
            &statuses,
            "POST",
            "/api/v1/nodus/sync/diff",
            Some(json!({ "collection": self_collection, "since": root["hash"] })),
        )
        .await;
        expect_ok(status, &body, "/api/v1/nodus/sync/diff");
    })
    .await;
}

#[tokio::test]
async fn nodus_batch_scopes_follow_the_verb_it_names() {
    run_db_test(|store, app| async move {
        let pool = store.pool().clone();
        let reader = create_account(&pool, "nodus-verbs").await;
        let author = create_account(&pool, "nodus-verbs-author").await;
        let note = create_status(&pool, &author, "public note", "public", &[], &[]).await;
        let statuses = create_token(&pool, &reader, &["read:statuses"]).await;
        let accounts = create_token(&pool, &reader, &["read:accounts"]).await;
        let account_call = json!([{ "id": "a", "method": "account", "params": { "id": author } }]);

        // An account lookup is a `read:accounts` read, and a status read is not one.
        let (status, body) = support::send(
            &app,
            &statuses,
            "POST",
            "/api/v1/nodus/batch",
            Some(account_call.clone()),
        )
        .await;
        assert_eq!(status, StatusCode::FORBIDDEN, "{body}");
        assert!(body.contains("requires the read:accounts scope"), "{body}");

        let (status, body) = support::send(
            &app,
            &accounts,
            "POST",
            "/api/v1/nodus/batch",
            Some(account_call),
        )
        .await;
        let response = json_of(&expect_ok(status, &body, "/api/v1/nodus/batch"));
        assert!(
            response["results"][0]["value"]["id"] == json!(author),
            "{response}"
        );

        // A batch naming a verb the token cannot make refuses the batch as a whole: the
        // status call beside it does not run either.
        let mixed = json!([
            { "id": "s", "method": "status", "params": { "id": note } },
            { "id": "a", "method": "account", "params": { "id": author } },
        ]);
        let (status, body) =
            support::send(&app, &statuses, "POST", "/api/v1/nodus/batch", Some(mixed)).await;
        assert_eq!(status, StatusCode::FORBIDDEN, "{body}");
        assert!(body.contains("requires the read:accounts scope"), "{body}");
    })
    .await;
}

#[tokio::test]
async fn nodus_batch_hides_deleted_accounts_and_respects_the_viewers_domain_blocks() {
    run_db_test(|store, app| async move {
        let pool = store.pool().clone();
        let reader = create_account(&pool, "nodus-viewer").await;
        let token = create_token(&pool, &reader, &["read:accounts", "read:statuses"]).await;
        let deleted = create_account(&pool, "nodus-deleted").await;
        let gone = accounts::request_deletion(&pool, &deleted, chrono::Utc::now())
            .await
            .expect("request deletion")
            .expect("local account");
        assert!(gone.deleted_at.is_some());

        let remote = accounts::upsert_remote(
            &pool,
            &RemoteAccount {
                uri: "https://blocked.test/users/author",
                username: "author",
                domain: "blocked.test",
                display_name: "Author",
                note: "",
                avatar_url: None,
                header_url: None,
                inbox_url: Some("https://blocked.test/users/author/inbox"),
                shared_inbox_url: None,
                public_key_pem: None,
                locked: false,
                bot: false,
            },
        )
        .await
        .expect("remote account");
        let remote_note =
            create_status(&pool, &remote.id, "from a blocked host", "public", &[], &[]).await;

        let lookups = json!([
            { "id": "gone", "method": "account", "params": { "id": deleted } },
            { "id": "live", "method": "account", "params": { "id": reader } },
        ]);
        let (status, body) =
            support::send(&app, &token, "POST", "/api/v1/nodus/batch", Some(lookups)).await;
        let response = json_of(&expect_ok(status, &body, "/api/v1/nodus/batch"));
        assert_eq!(response["results"][0]["error"], json!("account not found"));
        assert_eq!(response["results"][1]["value"]["id"], json!(reader));

        let timeline = json!([
            {
                "id": "t",
                "method": "timeline",
                "params": { "name": "timeline:federated", "limit": 20 },
            }
        ]);
        let visible = |response: &Value| {
            response["results"][0]["value"]
                .to_string()
                .contains(&remote_note)
        };
        let (status, body) = support::send(
            &app,
            &token,
            "POST",
            "/api/v1/nodus/batch",
            Some(timeline.clone()),
        )
        .await;
        let response = json_of(&expect_ok(status, &body, "/api/v1/nodus/batch"));
        assert!(
            visible(&response),
            "unblocked host is on the timeline: {response}"
        );

        account_blocks::add(&pool, &reader, "blocked.test", BlockOptions::default())
            .await
            .expect("block the host");
        let (status, body) =
            support::send(&app, &token, "POST", "/api/v1/nodus/batch", Some(timeline)).await;
        let response = json_of(&expect_ok(status, &body, "/api/v1/nodus/batch"));
        assert!(
            !visible(&response),
            "a host the viewer blocked is not on their batch timeline: {response}"
        );
    })
    .await;
}

#[tokio::test]
async fn streaming_scope_matches_the_stream_kind() {
    run_db_test(|store, app| async move {
        let pool = store.pool().clone();
        let reader = create_account(&pool, "stream-scope").await;

        let cases: [(&str, &[&str], StatusCode); 7] = [
            ("user", &["push"], StatusCode::FORBIDDEN),
            ("user", &["read:notifications"], StatusCode::FORBIDDEN),
            ("user:notification", &["read:notifications"], StatusCode::OK),
            ("user:home", &["read:notifications"], StatusCode::FORBIDDEN),
            ("user:home", &["read:statuses"], StatusCode::OK),
            ("user", &["read"], StatusCode::OK),
            ("user:home", &["read"], StatusCode::OK),
        ];

        for (stream, scopes, expected) in cases {
            let token = create_token(&pool, &reader, scopes).await;
            let request = Request::builder()
                .uri(format!(
                    "/api/v1/streaming?stream={stream}&access_token={token}"
                ))
                .body(Body::empty())
                .expect("request");
            let response = app.clone().oneshot(request).await.expect("router response");
            let status = response.status();
            if expected == StatusCode::OK {
                // An accepted stream never ends on its own: dropping the body is the
                // disconnect, the same way a closed tab releases the subscription.
                assert_eq!(status, expected, "stream={stream} with {scopes:?}");
                drop(response);
                continue;
            }
            let body = response
                .into_body()
                .collect()
                .await
                .expect("body")
                .to_bytes();
            let body = String::from_utf8_lossy(&body).into_owned();
            assert_eq!(
                status, expected,
                "stream={stream} with {scopes:?} answered {status}: {body}"
            );
            assert!(body.contains("requires the"), "{body}");
        }
    })
    .await;
}

/// The next body chunk, or a panic when none arrives in time.
async fn next_chunk(body: &mut Body, within: Duration, what: &str) -> String {
    let frame = tokio::time::timeout(within, body.frame())
        .await
        .unwrap_or_else(|_| panic!("no {what} within {within:?}"))
        .expect("stream ended unexpectedly")
        .expect("body frame");
    let data = frame.into_data().expect("data frame");
    String::from_utf8_lossy(&data).into_owned()
}

#[tokio::test]
async fn a_revoked_token_closes_an_open_stream() {
    // One second instead of the production fifteen, so the re-check is observable without
    // sleeping through the real interval.
    std::env::set_var("NODUS_STREAM_KEEPALIVE_SECS", "1");
    run_db_test(|store, app| async move {
        let pool = store.pool().clone();
        let reader = create_account(&pool, "revoked").await;
        let token = create_token(&pool, &reader, &["read"]).await;
        let request = Request::builder()
            .uri(format!(
                "/api/v1/streaming?stream=user&access_token={token}"
            ))
            .body(Body::empty())
            .expect("request");
        let response = app.oneshot(request).await.expect("router response");
        assert_eq!(response.status(), StatusCode::OK);
        let mut body = response.into_body();
        let opening = next_chunk(&mut body, Duration::from_secs(2), "opening comment").await;
        assert!(opening.starts_with(':'), "got {opening:?}");

        // Revoke the way an app revocation or a password reset does.
        let digest = format!("{:x}", Sha256::digest(token.as_bytes()));
        sqlx::query("UPDATE oauth_token SET revoked_at = now() WHERE token_hash = $1")
            .bind(&digest)
            .execute(&pool)
            .await
            .expect("revoke the token");

        // The stream ends on a later beat rather than outliving the token that opened it.
        let ended = tokio::time::timeout(Duration::from_secs(6), async {
            while let Some(frame) = body.frame().await {
                if frame.is_err() {
                    break;
                }
            }
        })
        .await;
        assert!(
            ended.is_ok(),
            "the stream stayed open after its token was revoked"
        );
    })
    .await;
    std::env::remove_var("NODUS_STREAM_KEEPALIVE_SECS");
}
