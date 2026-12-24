//! Local account tags edited through `PATCH /api/v1/accounts/update_credentials`.
//!
//! A local tag is stored in `account.roles` as a `badge: true` entry and emitted by
//! `verify_credentials` and every other `AccountDto` read. The tests drive the forms a
//! profile editor sends: JSON array/string, repeated form fields, comma-separated fields
//! and multipart, plus the limits and the remote-account refusal.

mod support;

use axum::body::Body;
use axum::http::{header, Request, StatusCode};
use axum::Router;
use http_body_util::BodyExt;
use serde_json::{json, Value};
use tower::ServiceExt;

use nodus_server_core::Id;
use nodus_server_store::accounts::{self, RemoteAccount};
use support::{create_account, create_token, json_of, run_db_test, send, send_anon, send_form};

const CREDENTIALS: &str = "/api/v1/accounts/update_credentials";
const VERIFY: &str = "/api/v1/accounts/verify_credentials";

fn tag(name: &str) -> Value {
    json!({
        "name": name,
        "color": null,
        "icon_url": null,
        "description": "",
        "badge": true,
    })
}

fn tags(names: &[&str]) -> Value {
    Value::Array(names.iter().map(|name| tag(name)).collect())
}

async fn multipart_patch(
    app: &Router,
    token: &str,
    fields: &[(&str, &str)],
) -> (StatusCode, String) {
    let boundary = format!("----nodus-tags-{}", Id::new());
    let mut body = Vec::new();
    for (name, value) in fields {
        body.extend_from_slice(
            format!(
                "--{boundary}\r\nContent-Disposition: form-data; name=\"{name}\"\r\n\r\n{value}\r\n"
            )
            .as_bytes(),
        );
    }
    body.extend_from_slice(format!("--{boundary}--\r\n").as_bytes());
    let request = Request::builder()
        .method("PATCH")
        .uri(CREDENTIALS)
        .header(header::AUTHORIZATION, format!("Bearer {token}"))
        .header(
            header::CONTENT_TYPE,
            format!("multipart/form-data; boundary={boundary}"),
        )
        .body(Body::from(body))
        .expect("multipart request");
    let response = app.clone().oneshot(request).await.expect("response");
    let status = response.status();
    let bytes = response
        .into_body()
        .collect()
        .await
        .expect("body")
        .to_bytes();
    (status, String::from_utf8_lossy(&bytes).into_owned())
}

fn reason(body: &str) -> String {
    json_of(body)["error"]
        .as_str()
        .unwrap_or_default()
        .to_owned()
}

#[tokio::test]
async fn json_tags_are_plain_text_and_round_trip_through_account_documents() {
    run_db_test(|store, app| async move {
        let pool = store.pool().clone();
        let id = create_account(&pool, "tagged").await;
        let token = create_token(&pool, &id, &["read", "write"]).await;

        let (status, body) = send(
            &app,
            &token,
            "PATCH",
            CREDENTIALS,
            Some(json!({
                "tags": [" Rust ", "Art", "Rust", "<b>Staff & Friends</b>", "bad\u{0}tag"]
            })),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "body was {body}");
        let expected = tags(&["Rust", "Art", "Staff & Friends", "badtag"]);
        let document = json_of(&body);
        assert_eq!(document["roles"], expected);
        assert_eq!(
            document["role"],
            Value::Null,
            "profile tags are not the staff role"
        );

        let (status, body) = send(&app, &token, "GET", VERIFY, None).await;
        assert_eq!(status, StatusCode::OK, "body was {body}");
        assert_eq!(json_of(&body)["roles"], expected);

        let (status, body) = send_anon(&app, "GET", &format!("/api/v1/accounts/{id}")).await;
        assert_eq!(status, StatusCode::OK, "body was {body}");
        assert_eq!(json_of(&body)["roles"], expected);

        let (status, body) = send(
            &app,
            &token,
            "PATCH",
            CREDENTIALS,
            Some(json!({ "tags": "Design, Cats" })),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "body was {body}");
        assert_eq!(json_of(&body)["roles"], tags(&["Design", "Cats"]));

        let (status, body) = send(
            &app,
            &token,
            "PATCH",
            CREDENTIALS,
            Some(json!({ "display_name": "Renamed" })),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "body was {body}");
        assert_eq!(
            json_of(&body)["roles"],
            tags(&["Design", "Cats"]),
            "omitting tags leaves them alone"
        );

        let (status, body) = send(
            &app,
            &token,
            "PATCH",
            CREDENTIALS,
            Some(json!({ "tags": [] })),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "body was {body}");
        assert_eq!(json_of(&body)["roles"], json!([]), "an empty list clears");
    })
    .await;
}

#[tokio::test]
async fn form_and_multipart_bodies_accept_repeated_and_comma_separated_tags() {
    run_db_test(|store, app| async move {
        let pool = store.pool().clone();
        let id = create_account(&pool, "formtags").await;
        let token = create_token(&pool, &id, &["read", "write"]).await;

        let (status, body) = send_form(
            &app,
            &token,
            "PATCH",
            CREDENTIALS,
            &[("tags", "Rust"), ("tags", "Art, Rust"), ("tags", "")],
        )
        .await;
        assert_eq!(status, StatusCode::OK, "body was {body}");
        assert_eq!(json_of(&body)["roles"], tags(&["Rust", "Art"]));

        let (status, body) = send_form(
            &app,
            &token,
            "PATCH",
            CREDENTIALS,
            &[("tags", "Design, Cats")],
        )
        .await;
        assert_eq!(status, StatusCode::OK, "body was {body}");
        assert_eq!(json_of(&body)["roles"], tags(&["Design", "Cats"]));

        let (status, body) = send_form(
            &app,
            &token,
            "PATCH",
            CREDENTIALS,
            &[("display_name", "Renamed")],
        )
        .await;
        assert_eq!(status, StatusCode::OK, "body was {body}");
        assert_eq!(
            json_of(&body)["roles"],
            tags(&["Design", "Cats"]),
            "a form without tags leaves them alone"
        );

        let (status, body) =
            multipart_patch(&app, &token, &[("tags", "Photo"), ("tags", "Video, Photo")]).await;
        assert_eq!(status, StatusCode::OK, "body was {body}");
        assert_eq!(json_of(&body)["roles"], tags(&["Photo", "Video"]));

        let (status, body) = send_form(&app, &token, "PATCH", CREDENTIALS, &[("tags", "")]).await;
        assert_eq!(status, StatusCode::OK, "body was {body}");
        assert_eq!(
            json_of(&body)["roles"],
            json!([]),
            "an empty form value clears the tags"
        );
    })
    .await;
}

#[tokio::test]
async fn an_overlong_or_too_many_tags_request_is_refused_without_storing_any() {
    run_db_test(|store, app| async move {
        let pool = store.pool().clone();
        let id = create_account(&pool, "taglimits").await;
        let token = create_token(&pool, &id, &["read", "write"]).await;

        let (status, body) = send(
            &app,
            &token,
            "PATCH",
            CREDENTIALS,
            Some(json!({ "tags": ["x".repeat(33)] })),
        )
        .await;
        assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "body was {body}");
        assert!(reason(&body).contains("32 characters"), "{body}");

        let many: Vec<String> = (0..17).map(|index| format!("tag{index}")).collect();
        let (status, body) = send(
            &app,
            &token,
            "PATCH",
            CREDENTIALS,
            Some(json!({ "tags": many })),
        )
        .await;
        assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "body was {body}");
        assert!(reason(&body).contains("at most 16 tags"), "{body}");

        let (_, body) = send(&app, &token, "GET", VERIFY, None).await;
        assert_eq!(
            json_of(&body)["roles"],
            json!([]),
            "a refused tags save stores nothing"
        );
    })
    .await;
}

#[tokio::test]
async fn remote_account_roles_cannot_be_edited_through_update_credentials() {
    run_db_test(|store, app| async move {
        let pool = store.pool().clone();
        let uri = "https://remote.test/users/tagger";
        let remote = accounts::upsert_remote(
            &pool,
            &RemoteAccount {
                uri,
                username: "tagger",
                domain: "remote.test",
                display_name: "Remote",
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
        .expect("seed remote account")
        .id;
        let remote_roles = tags(&["Member"]);
        accounts::set_roles(&pool, uri, &remote_roles)
            .await
            .expect("set remote roles")
            .expect("remote account");
        let token = create_token(&pool, &remote, &["read", "write"]).await;

        let (status, body) = send(
            &app,
            &token,
            "PATCH",
            CREDENTIALS,
            Some(json!({ "tags": ["Hacked"] })),
        )
        .await;
        assert_eq!(status, StatusCode::FORBIDDEN, "body was {body}");

        let row = store
            .account(&remote)
            .await
            .expect("read remote account")
            .expect("row");
        assert_eq!(row.roles, remote_roles);
        assert_eq!(row.display_name, "Remote");
    })
    .await;
}
