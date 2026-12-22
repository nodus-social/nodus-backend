//! The drive's REST surface: folders, uploads, ranges, quota and blob lifetime.
//!
//! Every test drives the real router against a schema of its own, so the accounts,
//! tokens and rows are the harness's, not fixtures invented here.

mod support;

use std::sync::Once;

use axum::body::{Body, Bytes};
use axum::http::{header, HeaderMap, Request, StatusCode};
use axum::Router;
use http_body_util::BodyExt;
use sha2::{Digest, Sha256};
use tower::ServiceExt;

use nodus_server_core::Id;
use uuid::Uuid;

use support::{create_account, create_token, run_db_test};

static DRIVE_ENV: Once = Once::new();

/// The drive's own quota is small on purpose: a test can then fill it with a handful of
/// bytes, and every other upload in this binary is well under it.
const QUOTA: i64 = 4096;

/// The key this binary signs share links with.
const SHARE_SECRET: &str = "drive-share-test-secret";

/// A 1×1 RGBA PNG: real media, so the upload sniffer recognises it.
#[rustfmt::skip]
const TINY_PNG: &[u8] = &[
    0x89, 0x50, 0x4e, 0x47, 0x0d, 0x0a, 0x1a, 0x0a, 0x00, 0x00, 0x00, 0x0d,
    0x49, 0x48, 0x44, 0x52, 0x00, 0x00, 0x00, 0x01, 0x00, 0x00, 0x00, 0x01,
    0x08, 0x06, 0x00, 0x00, 0x00, 0x1f, 0x15, 0xc4, 0x89, 0x00, 0x00, 0x00,
    0x0a, 0x49, 0x44, 0x41, 0x54, 0x78, 0x9c, 0x63, 0x00, 0x01, 0x00, 0x00,
    0x05, 0x00, 0x01, 0x0d, 0x0a, 0x2d, 0xb4, 0x00, 0x00, 0x00, 0x00, 0x49,
    0x45, 0x4e, 0x44, 0xae, 0x42, 0x60, 0x82,
];

fn init_drive_env() {
    DRIVE_ENV.call_once(|| {
        let media = std::env::temp_dir().join(format!("nodus-drive-{}", Id::new()));
        std::fs::create_dir_all(&media).expect("create temp media dir");
        std::env::set_var("NODUS_MEDIA_DIR", &media);
        std::env::set_var("NODUS_DRIVE_QUOTA_BYTES", QUOTA.to_string());
        // No cluster: the local disk is the only store, which is what the blob checks
        // below look at.
        std::env::remove_var("NODUS_MEDIA_CLUSTER_URL");
        std::env::remove_var("NODUS_MEDIA_CLUSTER_TOKEN");
        // A known key, so an expired or foreign token can be minted here and handed to
        // the unauthenticated route exactly as a stranger would send it.
        std::env::set_var("NODUS_DRIVE_SHARE_SECRET", SHARE_SECRET);
    });
}

fn media_dir() -> std::path::PathBuf {
    std::path::PathBuf::from(std::env::var("NODUS_MEDIA_DIR").expect("media dir"))
}

fn hex(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}

/// One request with full control over headers and body, answered raw.
async fn raw(
    app: &Router,
    method: &str,
    uri: &str,
    token: Option<&str>,
    headers: &[(&str, &str)],
    body: Body,
) -> (StatusCode, HeaderMap, Bytes) {
    let mut builder = Request::builder().method(method).uri(uri);
    if let Some(token) = token {
        builder = builder.header(header::AUTHORIZATION, format!("Bearer {token}"));
    }
    for (name, value) in headers {
        builder = builder.header(*name, *value);
    }
    let response = app
        .clone()
        .oneshot(builder.body(body).expect("request"))
        .await
        .expect("router response");
    let status = response.status();
    let headers = response.headers().clone();
    let bytes = response
        .into_body()
        .collect()
        .await
        .expect("body")
        .to_bytes();
    (status, headers, bytes)
}

async fn json(
    app: &Router,
    method: &str,
    uri: &str,
    token: &str,
    body: Option<serde_json::Value>,
) -> (StatusCode, serde_json::Value) {
    let (body, headers): (Body, Vec<(&str, &str)>) = match body {
        None => (Body::empty(), Vec::new()),
        Some(value) => (
            Body::from(value.to_string()),
            vec![(header::CONTENT_TYPE.as_str(), "application/json")],
        ),
    };
    let (status, _, bytes) = raw(app, method, uri, Some(token), &headers, body).await;
    let value = serde_json::from_slice(&bytes).unwrap_or(serde_json::Value::Null);
    (status, value)
}

/// A multipart upload: `file` plus whatever text fields the test needs.
fn multipart(
    uri: &str,
    token: &str,
    filename: &str,
    content_type: &str,
    payload: &[u8],
    fields: &[(&str, &str)],
) -> Request<Body> {
    let boundary = format!("----nodus-drive-{}", Id::new());
    let mut body = Vec::with_capacity(payload.len() + 512);
    for (name, value) in fields {
        body.extend_from_slice(
            format!("--{boundary}\r\nContent-Disposition: form-data; name=\"{name}\"\r\n\r\n{value}\r\n")
                .as_bytes(),
        );
    }
    body.extend_from_slice(
        format!(
            "--{boundary}\r\n\
             Content-Disposition: form-data; name=\"file\"; filename=\"{filename}\"\r\n\
             Content-Type: {content_type}\r\n\r\n"
        )
        .as_bytes(),
    );
    body.extend_from_slice(payload);
    body.extend_from_slice(format!("\r\n--{boundary}--\r\n").as_bytes());

    Request::builder()
        .method("POST")
        .uri(uri)
        .header(header::AUTHORIZATION, format!("Bearer {token}"))
        .header(
            header::CONTENT_TYPE,
            format!("multipart/form-data; boundary={boundary}"),
        )
        .body(Body::from(body))
        .expect("multipart request")
}

async fn upload(
    app: &Router,
    token: &str,
    filename: &str,
    payload: &[u8],
    fields: &[(&str, &str)],
) -> (StatusCode, serde_json::Value) {
    let response = app
        .clone()
        .oneshot(multipart(
            "/api/v1/drive/files",
            token,
            filename,
            "text/plain",
            payload,
            fields,
        ))
        .await
        .expect("upload response");
    let status = response.status();
    let bytes = response
        .into_body()
        .collect()
        .await
        .expect("body")
        .to_bytes();
    (
        status,
        serde_json::from_slice(&bytes).unwrap_or(serde_json::Value::Null),
    )
}

/// The path half of a share url, which is what a stranger fetches.
fn share_path(url: &str) -> String {
    let at = url
        .find("/media/share/")
        .unwrap_or_else(|| panic!("not a share url: {url}"));
    url[at..].to_owned()
}

/// A share token for `digest`, signed with this binary's key, expiring at `expires_at`.
fn share_token(digest: &str, seconds_from_now: i64) -> String {
    use std::time::{Duration, SystemTime};
    let expires_at = if seconds_from_now >= 0 {
        SystemTime::now() + Duration::from_secs(seconds_from_now.unsigned_abs())
    } else {
        SystemTime::now() - Duration::from_secs(seconds_from_now.unsigned_abs())
    };
    nodus_storage::Capability::mint(SHARE_SECRET.as_bytes(), digest, "original", expires_at)
}

fn s(value: &serde_json::Value, key: &str) -> String {
    value
        .get(key)
        .and_then(serde_json::Value::as_str)
        .unwrap_or_else(|| panic!("{key} missing from {value}"))
        .to_owned()
}

#[tokio::test]
async fn folders_are_created_listed_renamed_and_moved() {
    init_drive_env();
    run_db_test(|store, app| async move {
        let account = create_account(store.pool(), "drive_folders").await;
        let token = create_token(store.pool(), &account, &["read:drive", "write:drive"]).await;

        let (status, tree) = json(
            &app,
            "POST",
            "/api/v1/drive/folders",
            &token,
            Some(serde_json::json!({ "name": "photos" })),
        )
        .await;
        assert_eq!(status, StatusCode::CREATED, "{tree}");
        let photos = s(&tree, "id");

        let (status, child) = json(
            &app,
            "POST",
            "/api/v1/drive/folders",
            &token,
            Some(serde_json::json!({ "parent_id": photos, "name": "2024" })),
        )
        .await;
        assert_eq!(status, StatusCode::CREATED, "{child}");
        let year = s(&child, "id");

        let (status, nested) = json(
            &app,
            "POST",
            "/api/v1/drive/folders",
            &token,
            Some(serde_json::json!({ "parent_id": year, "name": "spring" })),
        )
        .await;
        assert_eq!(status, StatusCode::CREATED, "{nested}");
        let spring = s(&nested, "id");

        let (status, tree) = json(&app, "GET", "/api/v1/drive/folders", &token, None).await;
        assert_eq!(status, StatusCode::OK);
        let roots = tree["folders"].as_array().expect("roots");
        assert_eq!(roots.len(), 1, "one root: {tree}");
        assert_eq!(s(&roots[0], "name"), "photos");
        assert_eq!(roots[0]["children"][0]["name"], "2024");
        assert_eq!(roots[0]["children"][0]["children"][0]["name"], "spring");

        // Rename, and re-parent to the root with an explicit null.
        let (status, renamed) = json(
            &app,
            "PATCH",
            &format!("/api/v1/drive/folders/{photos}"),
            &token,
            Some(serde_json::json!({ "name": "pictures" })),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{renamed}");
        assert_eq!(s(&renamed, "name"), "pictures");

        let (status, moved) = json(
            &app,
            "PATCH",
            &format!("/api/v1/drive/folders/{spring}"),
            &token,
            Some(serde_json::json!({ "parent_id": null })),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{moved}");
        assert_eq!(moved["parent_id"], serde_json::Value::Null);

        // A move into a descendant would detach the subtree into a cycle.
        let (status, body) = json(
            &app,
            "PATCH",
            &format!("/api/v1/drive/folders/{photos}"),
            &token,
            Some(serde_json::json!({ "parent_id": year })),
        )
        .await;
        assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{body}");
        assert_eq!(s(&body, "error"), "a folder cannot be moved inside itself");

        // A folder in another account is not a parent, and not visible either.
        let stranger = create_account(store.pool(), "drive_stranger").await;
        let stranger_token =
            create_token(store.pool(), &stranger, &["read:drive", "write:drive"]).await;
        let (status, _) = json(
            &app,
            "PATCH",
            &format!("/api/v1/drive/folders/{photos}"),
            &stranger_token,
            Some(serde_json::json!({ "name": "mine now" })),
        )
        .await;
        assert_eq!(status, StatusCode::NOT_FOUND);
        let (status, _) = json(
            &app,
            "DELETE",
            &format!("/api/v1/drive/folders/{photos}"),
            &stranger_token,
            None,
        )
        .await;
        assert_eq!(status, StatusCode::NOT_FOUND);
    })
    .await;
}

#[tokio::test]
async fn an_upload_stores_bytes_and_a_duplicate_costs_nothing() {
    init_drive_env();
    run_db_test(|store, app| async move {
        let account = create_account(store.pool(), "drive_upload").await;
        let token = create_token(store.pool(), &account, &["read:drive", "write:drive"]).await;
        let payload = b"hello drive".as_slice();
        let digest = hex(payload);

        let (status, first) = upload(&app, &token, "hello.txt", payload, &[]).await;
        assert_eq!(status, StatusCode::CREATED, "{first}");
        assert_eq!(s(&first, "sha256"), digest);
        assert_eq!(s(&first, "processing_state"), "ready");
        assert_eq!(s(&first, "filename"), "hello.txt");
        assert!(
            media_dir().join(&digest).exists(),
            "the bytes were written under the media root"
        );

        let (status, summary) = json(&app, "GET", "/api/v1/drive", &token, None).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(summary["used_bytes"], payload.len() as i64);
        assert_eq!(summary["objects"], 1);
        assert_eq!(summary["folders"], 0);

        // The same bytes again: a second row, the same digest, no new bytes.
        let (status, second) = upload(&app, &token, "hello-again.txt", payload, &[]).await;
        assert_eq!(status, StatusCode::CREATED, "{second}");
        assert_eq!(s(&second, "sha256"), digest);
        assert_ne!(s(&second, "id"), s(&first, "id"));

        let (_, summary) = json(&app, "GET", "/api/v1/drive", &token, None).await;
        assert_eq!(
            summary["used_bytes"],
            payload.len() as i64,
            "a duplicate digest occupies the drive once"
        );
        assert_eq!(summary["objects"], 2);

        let (status, files) = json(&app, "GET", "/api/v1/drive/files", &token, None).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(files.as_array().expect("files").len(), 2);

        // Somebody else's id does not exist for this caller, and never answers 403.
        let stranger = create_account(store.pool(), "drive_upload_stranger").await;
        let stranger_token =
            create_token(store.pool(), &stranger, &["read:drive", "write:drive"]).await;
        let id = s(&first, "id");
        let (status, _) = json(
            &app,
            "PATCH",
            &format!("/api/v1/drive/files/{id}"),
            &stranger_token,
            Some(serde_json::json!({ "filename": "stolen.txt" })),
        )
        .await;
        assert_eq!(status, StatusCode::NOT_FOUND);
        let (status, _, _) = raw(
            &app,
            "GET",
            &format!("/api/v1/drive/files/{id}/content"),
            Some(&stranger_token),
            &[],
            Body::empty(),
        )
        .await;
        assert_eq!(status, StatusCode::NOT_FOUND);
        let (status, _) = json(
            &app,
            "DELETE",
            &format!("/api/v1/drive/files/{id}"),
            &stranger_token,
            None,
        )
        .await;
        assert_eq!(status, StatusCode::NOT_FOUND);
    })
    .await;
}

#[tokio::test]
async fn an_upload_over_the_quota_is_refused_before_a_byte_is_written() {
    init_drive_env();
    run_db_test(|store, app| async move {
        let account = create_account(store.pool(), "drive_quota").await;
        let token = create_token(store.pool(), &account, &["read:drive", "write:drive"]).await;

        let payload = vec![b'x'; usize::try_from(QUOTA).expect("fits") + 1];
        let digest = hex(&payload);
        let (status, body) = upload(&app, &token, "too-big.bin", &payload, &[]).await;
        assert_eq!(status, StatusCode::PAYLOAD_TOO_LARGE, "{body}");
        assert_eq!(s(&body, "error"), "the drive is full");
        assert!(
            !media_dir().join(&digest).exists(),
            "a refused upload writes nothing"
        );

        let (_, summary) = json(&app, "GET", "/api/v1/drive", &token, None).await;
        assert_eq!(summary["used_bytes"], 0);
        assert_eq!(summary["objects"], 0);
    })
    .await;
}

#[tokio::test]
async fn content_honours_ranges_and_reports_its_length() {
    init_drive_env();
    run_db_test(|store, app| async move {
        let account = create_account(store.pool(), "drive_ranges").await;
        let token = create_token(store.pool(), &account, &["read:drive", "write:drive"]).await;
        let payload = b"0123456789ab".as_slice();

        let (status, object) = upload(&app, &token, "digits.txt", payload, &[]).await;
        assert_eq!(status, StatusCode::CREATED, "{object}");
        let uri = format!("/api/v1/drive/files/{}/content", s(&object, "id"));

        let (status, headers, bytes) =
            raw(&app, "GET", &uri, Some(&token), &[], Body::empty()).await;
        assert_eq!(status, StatusCode::OK);
        // Non-media bytes are stored as opaque bytes whatever header uploaded them.
        assert_eq!(headers[header::CONTENT_TYPE], "application/octet-stream");
        assert_eq!(
            headers[header::CONTENT_DISPOSITION],
            "attachment; filename=\"digits.txt\""
        );
        assert_eq!(headers[header::ACCEPT_RANGES], "bytes");
        assert_eq!(headers[header::CONTENT_LENGTH], "12");
        assert_eq!(bytes.as_ref(), payload);

        let (status, headers, bytes) = raw(
            &app,
            "GET",
            &uri,
            Some(&token),
            &[("range", "bytes=0-3")],
            Body::empty(),
        )
        .await;
        assert_eq!(status, StatusCode::PARTIAL_CONTENT);
        assert_eq!(bytes.len(), 4);
        assert_eq!(bytes.as_ref(), b"0123");
        assert_eq!(headers[header::CONTENT_LENGTH], "4");
        assert_eq!(headers[header::CONTENT_RANGE], "bytes 0-3/12");

        let (status, headers, _) = raw(
            &app,
            "GET",
            &uri,
            Some(&token),
            &[("range", "bytes=999-")],
            Body::empty(),
        )
        .await;
        assert_eq!(status, StatusCode::RANGE_NOT_SATISFIABLE);
        assert_eq!(headers[header::CONTENT_RANGE], "bytes */12");

        // A header this store cannot read is ignored: the whole body is the answer.
        let (status, headers, bytes) = raw(
            &app,
            "GET",
            &uri,
            Some(&token),
            &[("range", "bytes=x")],
            Body::empty(),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(headers[header::CONTENT_LENGTH], "12");
        assert_eq!(bytes.as_ref(), payload);
    })
    .await;
}

#[tokio::test]
async fn a_deleted_file_frees_its_bytes_only_when_nothing_else_needs_them() {
    init_drive_env();
    run_db_test(|store, app| async move {
        let account = create_account(store.pool(), "drive_delete").await;
        let token = create_token(store.pool(), &account, &["read:drive", "write:drive"]).await;
        let payload = b"pinned by a post".as_slice();
        let digest = hex(payload);

        let (status, object) = upload(&app, &token, "post.png", payload, &[]).await;
        assert_eq!(status, StatusCode::CREATED, "{object}");
        let id = s(&object, "id");

        // A published post still shows these bytes, as a `media_attachment` with the
        // same digest and no foreign key back to the drive.
        sqlx::query(
            "INSERT INTO media_attachment (id, account_id, digest, content_type, size) \
             VALUES ($1, $2, $3, 'text/plain', $4)",
        )
        .bind(Id::new().to_string())
        .bind(&account)
        .bind(&digest)
        .bind(i64::try_from(payload.len()).expect("fits"))
        .execute(store.pool())
        .await
        .expect("insert attachment");

        let (status, _, _) = raw(
            &app,
            "DELETE",
            &format!("/api/v1/drive/files/{id}"),
            Some(&token),
            &[],
            Body::empty(),
        )
        .await;
        assert_eq!(status, StatusCode::NO_CONTENT);
        assert!(
            media_dir().join(&digest).exists(),
            "an attachment still points at these bytes"
        );

        // Nothing references the second file: deleting it deletes the bytes too.
        let other = b"nobody wants me".as_slice();
        let other_digest = hex(other);
        let (status, second) = upload(&app, &token, "gone.bin", other, &[]).await;
        assert_eq!(status, StatusCode::CREATED, "{second}");
        assert!(media_dir().join(&other_digest).exists());

        let (status, _, _) = raw(
            &app,
            "DELETE",
            &format!("/api/v1/drive/files/{}", s(&second, "id")),
            Some(&token),
            &[],
            Body::empty(),
        )
        .await;
        assert_eq!(status, StatusCode::NO_CONTENT);
        assert!(
            !media_dir().join(&other_digest).exists(),
            "an unreferenced blob is unlinked"
        );
    })
    .await;
}

#[tokio::test]
async fn a_minted_share_link_streams_the_bytes_without_an_account() {
    init_drive_env();
    run_db_test(|store, app| async move {
        let account = create_account(store.pool(), "drive_share").await;
        let token = create_token(store.pool(), &account, &["read:drive", "write:drive"]).await;
        let payload = b"shared bytes".as_slice();
        let (status, object) = upload(
            &app,
            &token,
            "note.txt",
            payload,
            &[("visibility", "unlisted_link")],
        )
        .await;
        assert_eq!(status, StatusCode::CREATED, "{object}");
        let id = s(&object, "id");

        let (status, link) = json(
            &app,
            "POST",
            &format!("/api/v1/drive/files/{id}/share"),
            &token,
            Some(serde_json::json!({})),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{link}");
        assert!(link.get("expires_at").is_some(), "{link}");
        let uri = share_path(&s(&link, "url"));

        // No Authorization header at all: the token in the path is the credential.
        let (status, headers, body) = raw(&app, "GET", &uri, None, &[], Body::empty()).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body.as_ref(), payload);
        assert_eq!(
            headers[header::CONTENT_LENGTH].to_str().expect("length"),
            payload.len().to_string()
        );
        assert_eq!(headers[header::ACCEPT_RANGES], "bytes");
        let cache = headers[header::CACHE_CONTROL]
            .to_str()
            .expect("cache header")
            .to_owned();
        assert!(
            cache.starts_with("private, max-age="),
            "a share response was cached the wrong way: {cache}"
        );

        let (status, headers, body) = raw(
            &app,
            "GET",
            &uri,
            None,
            &[("range", "bytes=0-5")],
            Body::empty(),
        )
        .await;
        assert_eq!(status, StatusCode::PARTIAL_CONTENT);
        assert_eq!(body.as_ref(), b"shared");
        assert_eq!(
            headers[header::CONTENT_RANGE],
            format!("bytes 0-5/{}", payload.len())
        );

        let (status, ..) = raw(
            &app,
            "GET",
            &uri,
            None,
            &[("range", "bytes=99-")],
            Body::empty(),
        )
        .await;
        assert_eq!(status, StatusCode::RANGE_NOT_SATISFIABLE);
    })
    .await;
}

#[tokio::test]
async fn a_share_link_one_second_past_its_expiry_is_404() {
    init_drive_env();
    run_db_test(|store, app| async move {
        let account = create_account(store.pool(), "drive_share_expiry").await;
        let token = create_token(store.pool(), &account, &["read:drive", "write:drive"]).await;
        let payload = b"expires".as_slice();
        let (status, object) = upload(
            &app,
            &token,
            "soon.txt",
            payload,
            &[("visibility", "public_federated")],
        )
        .await;
        assert_eq!(status, StatusCode::CREATED, "{object}");
        let digest = hex(payload);

        // One second past the expiry is dead: `verify` is strict to the second.
        let expired = share_token(&digest, -1);
        let (status, _, _) = raw(
            &app,
            "GET",
            &format!("/media/share/{expired}"),
            None,
            &[],
            Body::empty(),
        )
        .await;
        assert_eq!(status, StatusCode::NOT_FOUND, "an expired link was served");

        // The same construction a minute out is served, so the 404 above is the expiry
        // and not the way the token was built.
        let live = share_token(&digest, 60);
        let (status, _, body) = raw(
            &app,
            "GET",
            &format!("/media/share/{live}"),
            None,
            &[],
            Body::empty(),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body.as_ref(), payload);
    })
    .await;
}

#[tokio::test]
async fn a_token_naming_bytes_nobody_stored_is_404() {
    init_drive_env();
    run_db_test(|store, app| async move {
        let _account = create_account(store.pool(), "drive_share_foreign").await;
        // A genuine signature over a digest with no blob: the token is the address, so a
        // token "for a different file" can only name bytes that do not exist.
        let digest = hex(b"bytes this instance has never seen");
        let forged = share_token(&digest, 60);
        let (status, _, _) = raw(
            &app,
            "GET",
            &format!("/media/share/{forged}"),
            None,
            &[],
            Body::empty(),
        )
        .await;
        assert_eq!(status, StatusCode::NOT_FOUND);

        // A token whose signature does not match its payload is the same 404, never a 403.
        let tampered = format!("{forged}x");
        let (status, _, _) = raw(
            &app,
            "GET",
            &format!("/media/share/{tampered}"),
            None,
            &[],
            Body::empty(),
        )
        .await;
        assert_eq!(status, StatusCode::NOT_FOUND);
    })
    .await;
}

#[tokio::test]
async fn a_private_file_cannot_mint_a_share_link() {
    init_drive_env();
    run_db_test(|store, app| async move {
        let account = create_account(store.pool(), "drive_share_private").await;
        let token = create_token(store.pool(), &account, &["read:drive", "write:drive"]).await;
        let (status, object) =
            upload(&app, &token, "mine.txt", b"for me only".as_slice(), &[]).await;
        assert_eq!(status, StatusCode::CREATED, "{object}");
        let (status, body) = json(
            &app,
            "POST",
            &format!("/api/v1/drive/files/{}/share", s(&object, "id")),
            &token,
            Some(serde_json::json!({})),
        )
        .await;
        assert_eq!(status, StatusCode::CONFLICT);
        assert_eq!(s(&body, "error"), "this file is private");
    })
    .await;
}

/// A multipart POST with only text fields — the shape `stored_object_id` arrives in.
async fn form(
    app: &Router,
    uri: &str,
    token: &str,
    fields: &[(&str, &str)],
) -> (StatusCode, serde_json::Value) {
    let boundary = format!("----nodus-form-{}", Id::new());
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
        .method("POST")
        .uri(uri)
        .header(header::AUTHORIZATION, format!("Bearer {token}"))
        .header(
            header::CONTENT_TYPE,
            format!("multipart/form-data; boundary={boundary}"),
        )
        .body(Body::from(body))
        .expect("form request");
    let response = app.clone().oneshot(request).await.expect("form response");
    let status = response.status();
    let bytes = response
        .into_body()
        .collect()
        .await
        .expect("body")
        .to_bytes();
    (
        status,
        serde_json::from_slice(&bytes).unwrap_or(serde_json::Value::Null),
    )
}

/// Attaching a stored object mints a second name for the same bytes and copies nothing.
#[tokio::test]
async fn a_stored_object_becomes_an_attachment_without_copying_its_bytes() {
    init_drive_env();
    run_db_test(|store, app| async move {
        let account = create_account(store.pool(), "drive_attach_media").await;
        let token = create_token(
            store.pool(),
            &account,
            &["read:drive", "write:drive", "write"],
        )
        .await;
        let payload = TINY_PNG;
        let (status, object) = upload(
            &app,
            &token,
            "photo.png",
            payload,
            &[("visibility", "unlisted_link")],
        )
        .await;
        assert_eq!(status, StatusCode::CREATED, "{object}");
        let object_id = s(&object, "id");

        let (_, before) = json(&app, "GET", "/api/v1/drive", &token, None).await;
        let (status, attachment) = form(
            &app,
            "/api/v1/media",
            &token,
            &[
                ("stored_object_id", object_id.as_str()),
                ("description", "the same bytes"),
            ],
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{attachment}");
        let attachment_id = s(&attachment, "id");
        assert!(
            s(&attachment, "url").ends_with(&format!("/media/{attachment_id}/compressed")),
            "{attachment}"
        );
        assert_eq!(s(&attachment, "description"), "the same bytes");
        assert_eq!(s(&attachment, "processing"), "ready");
        // The attachment carries the type the bytes sniffed as, not the upload header.
        assert_eq!(s(&attachment, "type"), "image");

        // No bytes were written for the attachment: same quota figure, same object count.
        let (_, after) = json(&app, "GET", "/api/v1/drive", &token, None).await;
        assert_eq!(after["used_bytes"], before["used_bytes"]);
        assert_eq!(after["objects"], before["objects"]);
        assert_eq!(before["used_bytes"], payload.len());
        assert!(media_dir().join(hex(payload)).exists());

        // One attachment per call, and another account can name none of these bytes.
        let stranger = create_account(store.pool(), "drive_attach_stranger").await;
        let stranger_token = create_token(store.pool(), &stranger, &["write"]).await;
        let (status, _) = form(
            &app,
            "/api/v1/media",
            &stranger_token,
            &[("stored_object_id", object_id.as_str())],
        )
        .await;
        assert_eq!(status, StatusCode::NOT_FOUND);
    })
    .await;
}

/// The drive route that puts a file on a post, without a byte of it moving.
#[tokio::test]
async fn an_object_attaches_to_a_post_through_the_drive_route() {
    init_drive_env();
    run_db_test(|store, app| async move {
        let account = create_account(store.pool(), "drive_attach_route").await;
        let token = create_token(store.pool(), &account, &["read:drive", "write:drive"]).await;
        let payload = TINY_PNG;
        let (status, object) = upload(&app, &token, "post.png", payload, &[]).await;
        assert_eq!(status, StatusCode::CREATED, "{object}");
        let id = s(&object, "id");

        let status_id = Id::new().to_string();
        sqlx::query(
            "INSERT INTO status (id, account_id, content, visibility) \
             VALUES ($1, $2, 'a post with a file', 'public')",
        )
        .bind(&status_id)
        .bind(&account)
        .execute(store.pool())
        .await
        .expect("insert status");

        let (status, attached) = json(
            &app,
            "POST",
            &format!("/api/v1/drive/files/{id}/attach"),
            &token,
            Some(serde_json::json!({ "status_id": status_id, "description": "alt text" })),
        )
        .await;
        assert_eq!(status, StatusCode::CREATED, "{attached}");
        let attachment_id = s(&attached, "attachment_id");
        assert!(
            s(&attached, "url").ends_with(&format!("/media/{attachment_id}/compressed")),
            "{attached}"
        );
        assert!(
            s(&attached, "preview_url").ends_with(&format!("/media/{attachment_id}/preview")),
            "{attached}"
        );

        // Zero-copy: the quota figure is still exactly the upload's.
        let (_, drive) = json(&app, "GET", "/api/v1/drive", &token, None).await;
        assert_eq!(drive["used_bytes"], payload.len());

        let (description, status_of): (String, Option<String>) =
            sqlx::query_as("SELECT description, status_id FROM media_attachment WHERE id = $1")
                .bind(&attachment_id)
                .fetch_one(store.pool())
                .await
                .expect("attachment row");
        assert_eq!(description, "alt text");
        assert_eq!(status_of.as_deref(), Some(status_id.as_str()));

        // Someone else's post is not a place to put this file, and a missing file is 404.
        let stranger = create_account(store.pool(), "drive_attach_other").await;
        let other_status = Id::new().to_string();
        sqlx::query(
            "INSERT INTO status (id, account_id, content, visibility) \
             VALUES ($1, $2, 'not yours', 'public')",
        )
        .bind(&other_status)
        .bind(&stranger)
        .execute(store.pool())
        .await
        .expect("insert other status");
        let (status, _) = json(
            &app,
            "POST",
            &format!("/api/v1/drive/files/{id}/attach"),
            &token,
            Some(serde_json::json!({ "status_id": other_status })),
        )
        .await;
        assert_eq!(status, StatusCode::NOT_FOUND);
        let (status, _) = json(
            &app,
            "POST",
            &format!("/api/v1/drive/files/{}/attach", Uuid::new_v4()),
            &token,
            Some(serde_json::json!({})),
        )
        .await;
        assert_eq!(status, StatusCode::NOT_FOUND);
    })
    .await;
}
