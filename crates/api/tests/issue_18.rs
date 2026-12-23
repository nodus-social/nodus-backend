//! Issue #18: stored XSS on the primary origin via an active media type.
//!
//! An uploader's multipart `Content-Type` is a claim, not a fact. Direct uploads accept
//! only the closed attachable allowlist, and `/media/{id}` sends sniff and sandbox headers
//! on every answer while forcing active catalogue content to a download.

mod support;

use std::path::PathBuf;
use std::sync::{Arc, Once};

use axum::body::{Body, Bytes};
use axum::http::{header, HeaderMap, Request, StatusCode};
use axum::Router;
use http_body_util::BodyExt;
use serde_json::Value;
use sha2::{Digest, Sha256};
use sqlx::PgPool;
use tower::ServiceExt;

use nodus_server_core::Id;
use nodus_server_media::serve::Serving;

use support::{create_account, create_token, run_db_test};

static ENV: Once = Once::new();

/// A 1×1 RGBA PNG: real media, so the upload accepts and the render pipeline can decode it.
#[rustfmt::skip]
const TINY_PNG: &[u8] = &[
    0x89, 0x50, 0x4e, 0x47, 0x0d, 0x0a, 0x1a, 0x0a, 0x00, 0x00, 0x00, 0x0d,
    0x49, 0x48, 0x44, 0x52, 0x00, 0x00, 0x00, 0x01, 0x00, 0x00, 0x00, 0x01,
    0x08, 0x06, 0x00, 0x00, 0x00, 0x1f, 0x15, 0xc4, 0x89, 0x00, 0x00, 0x00,
    0x0a, 0x49, 0x44, 0x41, 0x54, 0x78, 0x9c, 0x63, 0x00, 0x01, 0x00, 0x00,
    0x05, 0x00, 0x01, 0x0d, 0x0a, 0x2d, 0xb4, 0x00, 0x00, 0x00, 0x00, 0x49,
    0x45, 0x4e, 0x44, 0xae, 0x42, 0x60, 0x82,
];

const HTML_PAYLOAD: &[u8] = b"<!doctype html><script>alert(document.domain)</script>";
const SVG_PAYLOAD: &[u8] =
    b"<svg xmlns=\"http://www.w3.org/2000/svg\"><script>alert(1)</script></svg>";

fn init_env() {
    ENV.call_once(|| {
        let base = std::env::temp_dir().join(format!("nodus-issue-18-{}", Id::new()));
        std::fs::create_dir_all(base.join("variants")).expect("create media dirs");
        std::env::set_var("NODUS_MEDIA_DIR", &base);
        std::env::set_var("NODUS_MEDIA_VARIANTS_DIR", base.join("variants"));
        std::env::remove_var("NODUS_MEDIA_CLUSTER_URL");
        std::env::remove_var("NODUS_MEDIA_CLUSTER_TOKEN");
    });
}

fn media_dir() -> PathBuf {
    PathBuf::from(std::env::var("NODUS_MEDIA_DIR").expect("media dir"))
}

fn hex(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}

fn media_router(pool: &PgPool) -> Router {
    let root = media_dir();
    let variants = root.join("variants");
    std::fs::create_dir_all(&variants).expect("variants dir");
    let serving = Arc::new(Serving::new(
        pool.clone(),
        root,
        variants,
        "test-node".to_owned(),
        None,
    ));
    serving.router()
}

async fn send(app: &Router, request: Request<Body>) -> (StatusCode, HeaderMap, Bytes) {
    let response = app.clone().oneshot(request).await.expect("response");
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

async fn get(app: &Router, uri: &str) -> (StatusCode, HeaderMap, Bytes) {
    send(
        app,
        Request::builder()
            .method("GET")
            .uri(uri)
            .body(Body::empty())
            .expect("request"),
    )
    .await
}

fn multipart_upload(token: &str, filename: &str, declared: &str, payload: &[u8]) -> Request<Body> {
    let boundary = format!("----nodus-issue-18-{}", Id::new());
    let mut body = Vec::with_capacity(payload.len() + 512);
    body.extend_from_slice(
        format!(
            "--{boundary}\r\n\
             Content-Disposition: form-data; name=\"file\"; filename=\"{filename}\"\r\n\
             Content-Type: {declared}\r\n\r\n"
        )
        .as_bytes(),
    );
    body.extend_from_slice(payload);
    body.extend_from_slice(format!("\r\n--{boundary}--\r\n").as_bytes());
    Request::builder()
        .method("POST")
        .uri("/api/v1/media")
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
    declared: &str,
    payload: &[u8],
) -> (StatusCode, Value) {
    let (status, _, bytes) = send(app, multipart_upload(token, filename, declared, payload)).await;
    (
        status,
        serde_json::from_slice(&bytes).unwrap_or(Value::Null),
    )
}

async fn seed_attachment(pool: &PgPool, account: &str, content_type: &str, bytes: &[u8]) -> String {
    let digest = hex(bytes);
    std::fs::write(media_dir().join(&digest), bytes).expect("write original");
    let id = Id::new().to_string();
    sqlx::query(
        "INSERT INTO media_attachment (id, account_id, digest, content_type, size) \
         VALUES ($1, $2, $3, $4, $5)",
    )
    .bind(&id)
    .bind(account)
    .bind(&digest)
    .bind(content_type)
    .bind(i64::try_from(bytes.len()).expect("fits"))
    .execute(pool)
    .await
    .expect("insert attachment");
    id
}

fn s(value: &Value, key: &str) -> String {
    value
        .get(key)
        .and_then(Value::as_str)
        .unwrap_or_else(|| panic!("{key} missing from {value}"))
        .to_owned()
}

fn header<'a>(headers: &'a HeaderMap, name: &str) -> Option<&'a str> {
    headers.get(name).and_then(|value| value.to_str().ok())
}

/// The upload path refuses HTML and SVG claims, while a real PNG is stored and served
/// inline as the raster image it is.
#[tokio::test]
async fn direct_upload_refuses_active_content_types() {
    init_env();
    run_db_test(|store, app| async move {
        let account = create_account(store.pool(), "issue18_upload").await;
        let token = create_token(store.pool(), &account, &["read", "write"]).await;

        for (filename, declared, payload) in [
            ("evil.html", "text/html", HTML_PAYLOAD),
            ("evil.svg", "image/svg+xml", SVG_PAYLOAD),
        ] {
            let (status, body) = upload(&app, &token, filename, declared, payload).await;
            assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{body}");
            assert_eq!(s(&body, "error"), "Unsupported media type");
        }

        let count: i64 =
            sqlx::query_scalar("SELECT count(*) FROM media_attachment WHERE account_id = $1")
                .bind(&account)
                .fetch_one(store.pool())
                .await
                .expect("count attachments");
        assert_eq!(count, 0, "no active content became an attachment");

        let (status, uploaded) = upload(&app, &token, "real.png", "image/png", TINY_PNG).await;
        assert_eq!(status, StatusCode::OK, "{uploaded}");
        let attachment_id = s(&uploaded, "id");

        // The attachment is served inline as the raster image it is, with the guard
        // headers every public media answer carries.
        let media = media_router(store.pool());
        let (status, headers, body) = get(&media, &format!("/media/{attachment_id}")).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(header(&headers, "content-type"), Some("image/png"));
        assert_eq!(header(&headers, "x-content-type-options"), Some("nosniff"));
        assert_eq!(
            header(&headers, "content-security-policy"),
            Some("default-src 'none'; sandbox")
        );
        assert!(
            header(&headers, "content-disposition").is_none(),
            "a safe raster image may render inline"
        );
        assert_eq!(body.as_ref(), TINY_PNG);
    })
    .await;
}

/// Defence in depth: even a catalogue row that already says `text/html` or
/// `image/svg+xml` is answered as an opaque download with sniff and sandbox headers.
#[tokio::test]
async fn media_serving_forces_active_catalogue_types_to_safe_downloads() {
    init_env();
    run_db_test(|store, _app| async move {
        let account = create_account(store.pool(), "issue18_serve").await;
        let media = media_router(store.pool());

        for (content_type, payload) in [("text/html", HTML_PAYLOAD), ("image/svg+xml", SVG_PAYLOAD)]
        {
            let id = seed_attachment(store.pool(), &account, content_type, payload).await;
            let (status, headers, body) = get(&media, &format!("/media/{id}")).await;
            assert_eq!(status, StatusCode::OK);
            assert_eq!(
                header(&headers, "content-type"),
                Some("application/octet-stream"),
                "{content_type} kept its active type"
            );
            assert_eq!(
                header(&headers, "content-disposition"),
                Some("attachment"),
                "{content_type} was left inline"
            );
            assert_eq!(header(&headers, "x-content-type-options"), Some("nosniff"));
            assert_eq!(
                header(&headers, "content-security-policy"),
                Some("default-src 'none'; sandbox")
            );
            assert_eq!(body.as_ref(), payload);
        }
    })
    .await;
}
