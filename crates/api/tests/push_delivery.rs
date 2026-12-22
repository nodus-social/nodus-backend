//! Web Push delivery: the payload a browser can actually read, the alert filter, and the
//! two ways a dead endpoint leaves the table.
//!
//! The payload assertion decrypts with the subscription's own key pair. Checking the JSON
//! shape of the encrypted body would pass on a body no browser can open, which is the one
//! failure that matters here.

mod support;

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, Once};

use aes_gcm::aead::{Aead, KeyInit, Payload};
use aes_gcm::{Aes128Gcm, Nonce};
use axum::body::Bytes;
use axum::http::{HeaderMap, StatusCode};
use axum::routing::post;
use axum::Router;
use base64::Engine;
use hkdf::Hkdf;
use p256::ecdh::diffie_hellman;
use p256::elliptic_curve::rand_core::{OsRng, RngCore};
use p256::{EncodedPoint, PublicKey, SecretKey};
use serde_json::{json, Value};
use sha2::Sha256;

use nodus_server_api::webpush;
use nodus_server_core::Id;
use nodus_server_store::statuses::{self, NewStatus};
use nodus_server_store::{push, social};

use support::{create_account, run_db_test, test_vapid};

fn b64(bytes: &[u8]) -> String {
    base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(bytes)
}

/// The local stub listens on loopback, which the outbound guard refuses unless the host is
/// named. These tests play the operator naming it, once for the whole binary.
fn allow_loopback_stub() {
    static ALLOW: Once = Once::new();
    ALLOW.call_once(|| {
        std::env::set_var("NODUS_ALLOW_INSECURE_PEERS", "127.0.0.1");
        std::env::set_var("NODUS_ALLOW_PRIVATE_HOSTS", "127.0.0.1");
    });
}

fn alerts(mention: bool, follow: bool) -> Value {
    json!({
        "mention": mention,
        "reblog": false,
        "follow": follow,
        "follow_request": false,
        "favourite": false,
        "poll": false,
        "status": false,
        "update": false,
        "admin.sign_up": false,
        "admin.report": false,
    })
}

/// A browser's own key pair, as `PushManager.subscribe` would produce it.
fn browser_keys() -> (SecretKey, String, String) {
    let secret = SecretKey::random(&mut OsRng);
    let public = EncodedPoint::from(secret.public_key()).as_bytes().to_vec();
    let mut auth = [0u8; 16];
    OsRng.fill_bytes(&mut auth);
    (secret, b64(&public), b64(&auth))
}

/// One request a push service would have received.
#[derive(Clone)]
struct Captured {
    headers: HeaderMap,
    body: Vec<u8>,
}

/// An HTTP endpoint that records every request it receives and always answers `status`.
async fn stub(status: StatusCode) -> (String, Arc<Mutex<Vec<Captured>>>) {
    let requests = Arc::new(Mutex::new(Vec::new()));
    let recorded = requests.clone();
    let app = Router::new().route(
        "/push",
        post(move |headers: HeaderMap, body: Bytes| {
            let recorded = recorded.clone();
            async move {
                recorded.lock().expect("requests").push(Captured {
                    headers,
                    body: body.to_vec(),
                });
                (status, "")
            }
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind stub");
    let address = listener.local_addr().expect("stub address");
    tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    (format!("http://{address}/push"), requests)
}

/// Splits `vapid t=<jwt>,k=<server key>` into its two parts.
fn vapid_parts(value: &str) -> (&str, &str) {
    let rest = value
        .strip_prefix("vapid ")
        .unwrap_or_else(|| panic!("Authorization is not a vapid header: {value}"));
    let (token, key) = rest
        .rsplit_once(",k=")
        .unwrap_or_else(|| panic!("vapid header has no k= part: {value}"));
    let token = token
        .strip_prefix("t=")
        .unwrap_or_else(|| panic!("vapid header has no t= part: {value}"));
    (token, key)
}

/// The claims of an unverified JWT, which is all the audience check needs.
fn jwt_claims(token: &str) -> Value {
    let payload = token
        .split('.')
        .nth(1)
        .unwrap_or_else(|| panic!("JWT has no payload: {token}"));
    let bytes = base64::engine::general_purpose::URL_SAFE_NO_PAD
        .decode(payload)
        .unwrap_or_else(|error| panic!("JWT payload is not base64url: {error}"));
    serde_json::from_slice(&bytes)
        .unwrap_or_else(|error| panic!("JWT payload is not JSON: {error}"))
}

/// RFC 8291's decryption, written independently of [`webpush::encrypt`] so the test cannot
/// pass by sharing a mistake with the sender.
fn decrypt(secret: &SecretKey, auth: &str, body: &[u8]) -> Vec<u8> {
    let salt = &body[..16];
    let record_size = u32::from_be_bytes(body[16..20].try_into().expect("record size"));
    assert_eq!(record_size, 4096, "the sender's rs covers one record");
    let id_length = body[20] as usize;
    assert_eq!(
        id_length, 65,
        "the sender key is an uncompressed P-256 point"
    );
    let sender_public = &body[21..21 + id_length];
    let ciphertext = &body[21 + id_length..];

    let ua_public = EncodedPoint::from(secret.public_key()).as_bytes().to_vec();
    let sender = PublicKey::from_sec1_bytes(sender_public).expect("sender key");
    let shared = diffie_hellman(secret.to_nonzero_scalar(), sender.as_affine());

    let mut info = b"WebPush: info\x00".to_vec();
    info.extend_from_slice(&ua_public);
    info.extend_from_slice(sender_public);
    let auth = base64::engine::general_purpose::URL_SAFE_NO_PAD
        .decode(auth)
        .expect("auth base64");
    let ikm_hkdf = Hkdf::<Sha256>::new(Some(&auth), shared.raw_secret_bytes());
    let mut ikm = [0u8; 32];
    ikm_hkdf.expand(&info, &mut ikm).expect("ikm");

    let hkdf = Hkdf::<Sha256>::new(Some(salt), &ikm);
    let mut cek = [0u8; 16];
    hkdf.expand(b"Content-Encoding: aes128gcm\x00", &mut cek)
        .expect("cek");
    let mut nonce = [0u8; 12];
    hkdf.expand(b"Content-Encoding: nonce\x00", &mut nonce)
        .expect("nonce");

    let cipher = Aes128Gcm::new_from_slice(&cek).expect("cipher");
    let mut plaintext = cipher
        .decrypt(
            Nonce::from_slice(&nonce),
            // RFC 8188 section 2: the AEAD's additional authenticated data is empty.
            Payload {
                msg: ciphertext,
                aad: &[],
            },
        )
        .expect("decrypt");
    // The last-record delimiter ends the data; there is no padding after it.
    assert_eq!(
        plaintext.pop(),
        Some(0x02),
        "a single last record ends with the 0x02 delimiter"
    );
    plaintext
}

#[tokio::test]
async fn a_mention_payload_decrypts_and_a_follow_only_subscriber_is_skipped() {
    allow_loopback_stub();
    run_db_test(|store, _app| async move {
        let recipient = create_account(store.pool(), "push-delivery-mention").await;
        let actor = create_account(store.pool(), "push-delivery-actor").await;
        let status = Id::new().to_string();
        statuses::create(
            store.pool(),
            &NewStatus {
                id: &status,
                account_id: &actor,
                content: "A very particular sentence",
                content_html: "A very particular sentence",
                content_source: None,
                content_format: "html",
                spoiler_text: "",
                visibility: "public",
                sensitive: false,
                in_reply_to_id: None,
                in_reply_to_account_id: None,
                reblog_of_id: None,
                language: None,
            },
            &[],
            &[recipient.clone()],
            &[],
        )
        .await
        .expect("status");
        social::notify_with_note(
            store.pool(),
            &recipient,
            "mention",
            &actor,
            Some(&status),
            Some("A very particular sentence"),
        )
        .await
        .expect("notification");

        let (secret, p256dh, auth) = browser_keys();
        let (live, live_bodies) = stub(StatusCode::CREATED).await;
        let (dead, _dead_bodies) = stub(StatusCode::INTERNAL_SERVER_ERROR).await;
        let (quiet, quiet_bodies) = stub(StatusCode::CREATED).await;

        push::upsert(
            store.pool(),
            &recipient,
            &live,
            &p256dh,
            &auth,
            &alerts(true, false),
            None,
        )
        .await
        .expect("live subscription");
        push::upsert(
            store.pool(),
            &recipient,
            &dead,
            &p256dh,
            &auth,
            &alerts(true, false),
            None,
        )
        .await
        .expect("dead subscription");
        push::upsert(
            store.pool(),
            &recipient,
            &quiet,
            &p256dh,
            &auth,
            &alerts(false, true),
            None,
        )
        .await
        .expect("follow-only subscription");

        let report = webpush::deliver_due(store.pool(), &test_vapid(), 100)
            .await
            .expect("deliver");
        assert_eq!(report.sent, 1, "one live endpoint was reached");
        assert_eq!(report.failed, 1, "the 500 endpoint was counted, not fatal");

        let requests = live_bodies.lock().expect("live requests").clone();
        assert_eq!(requests.len(), 1, "the live endpoint got exactly one push");
        assert!(
            quiet_bodies.lock().expect("quiet requests").is_empty(),
            "a follow-only subscriber must not receive a mention"
        );

        let plaintext = decrypt(&secret, &auth, &requests[0].body);
        let payload: Value = serde_json::from_slice(&plaintext).expect("payload JSON");
        let (actor_name, actor_username): (String, String) =
            sqlx::query_as("SELECT display_name, username FROM account WHERE id = $1")
                .bind(&actor)
                .fetch_one(store.pool())
                .await
                .expect("actor name and username");
        // The whole object, not one field: a payload with a missing tag or a relative
        // route is still a payload a browser shows and cannot route.
        let expected = json!({
            "title": actor_name,
            "body": "A very particular sentence",
            "tag": format!("mention:{status}"),
            "data": { "url": format!("/@{actor_username}/{status}") },
            "icon": "/icon.png",
            "renotify": true,
        });
        assert_eq!(
            payload, expected,
            "the mention payload is exactly this: {payload}"
        );

        let subscriptions = push::list(store.pool(), &recipient).await.expect("list");
        assert_eq!(subscriptions.len(), 3, "one failure must not remove a row");
    })
    .await;
}

#[tokio::test]
async fn a_follow_payload_tags_the_account_and_points_at_the_profile() {
    allow_loopback_stub();
    run_db_test(|store, _app| async move {
        let recipient = create_account(store.pool(), "push-delivery-follow").await;
        let actor = create_account(store.pool(), "push-delivery-follow-actor").await;
        social::notify_with_note(store.pool(), &recipient, "follow", &actor, None, None)
            .await
            .expect("notification");

        let (secret, p256dh, auth) = browser_keys();
        let (endpoint, bodies) = stub(StatusCode::CREATED).await;
        push::upsert(
            store.pool(),
            &recipient,
            &endpoint,
            &p256dh,
            &auth,
            &alerts(false, true),
            None,
        )
        .await
        .expect("subscription");

        webpush::deliver_due(store.pool(), &test_vapid(), 100)
            .await
            .expect("deliver");
        let requests = bodies.lock().expect("requests").clone();
        assert_eq!(requests.len(), 1, "one delivered push");

        let plaintext = decrypt(&secret, &auth, &requests[0].body);
        let payload: Value = serde_json::from_slice(&plaintext).expect("payload JSON");
        let (actor_name, actor_username): (String, String) =
            sqlx::query_as("SELECT display_name, username FROM account WHERE id = $1")
                .bind(&actor)
                .fetch_one(store.pool())
                .await
                .expect("actor name and username");
        // A follow has no status: it tags and routes on the account, which is why its
        // payload differs from a mention's. It also has no `renotify`: a second notice
        // about the same follower repeats one fact and must not buzz again, and the whole
        // object below proves the key is absent.
        let expected = json!({
            "title": actor_name,
            "body": "You have a new follower",
            "tag": format!("follow:{actor}"),
            "data": { "url": format!("/@{actor_username}") },
            "icon": "/icon.png",
        });
        assert_eq!(
            payload, expected,
            "the follow payload is exactly this: {payload}"
        );
    })
    .await;
}

#[tokio::test]
async fn a_favourite_payload_replaces_the_banner_and_alerts_again() {
    allow_loopback_stub();
    run_db_test(|store, _app| async move {
        let recipient = create_account(store.pool(), "push-delivery-favourite").await;
        let actor = create_account(store.pool(), "push-delivery-favourite-actor").await;
        let status = Id::new().to_string();
        statuses::create(
            store.pool(),
            &NewStatus {
                id: &status,
                account_id: &recipient,
                content: "Favourited twice, heard twice",
                content_html: "Favourited twice, heard twice",
                content_source: None,
                content_format: "html",
                spoiler_text: "",
                visibility: "public",
                sensitive: false,
                in_reply_to_id: None,
                in_reply_to_account_id: None,
                reblog_of_id: None,
                language: None,
            },
            &[],
            &[],
            &[],
        )
        .await
        .expect("status");
        social::notify_with_note(
            store.pool(),
            &recipient,
            "favourite",
            &actor,
            Some(&status),
            None,
        )
        .await
        .expect("notification");

        let (secret, p256dh, auth) = browser_keys();
        let (endpoint, bodies) = stub(StatusCode::CREATED).await;
        let mut alerts = alerts(false, false);
        alerts["favourite"] = json!(true);
        push::upsert(
            store.pool(),
            &recipient,
            &endpoint,
            &p256dh,
            &auth,
            &alerts,
            None,
        )
        .await
        .expect("subscription");

        webpush::deliver_due(store.pool(), &test_vapid(), 100)
            .await
            .expect("deliver");
        let requests = bodies.lock().expect("requests").clone();
        assert_eq!(requests.len(), 1, "one delivered push");

        let plaintext = decrypt(&secret, &auth, &requests[0].body);
        let payload: Value = serde_json::from_slice(&plaintext).expect("payload JSON");
        let (actor_name,): (String,) =
            sqlx::query_as("SELECT display_name FROM account WHERE id = $1")
                .bind(&actor)
                .fetch_one(store.pool())
                .await
                .expect("actor name");
        let (recipient_username,): (String,) =
            sqlx::query_as("SELECT username FROM account WHERE id = $1")
                .bind(&recipient)
                .fetch_one(store.pool())
                .await
                .expect("recipient username");
        // A favourite coalesces on the status, so a second favouriter replaces the first
        // banner; `renotify` is what makes that replacement sound instead of vanishing.
        let expected = json!({
            "title": actor_name,
            "body": "Favourited twice, heard twice",
            "tag": format!("favourite:{status}"),
            "data": { "url": format!("/@{recipient_username}/{status}") },
            "icon": "/icon.png",
            "renotify": true,
        });
        assert_eq!(
            payload, expected,
            "the favourite payload is exactly this: {payload}"
        );
    })
    .await;
}

#[tokio::test]
async fn the_request_carries_the_headers_a_push_service_requires() {
    allow_loopback_stub();
    run_db_test(|store, _app| async move {
        let recipient = create_account(store.pool(), "push-delivery-headers").await;
        let actor = create_account(store.pool(), "push-delivery-headers-actor").await;
        social::notify_with_note(
            store.pool(),
            &recipient,
            "mention",
            &actor,
            None,
            Some("Headers"),
        )
        .await
        .expect("notification");

        let (_, p256dh, auth) = browser_keys();
        let (endpoint, requests) = stub(StatusCode::CREATED).await;
        push::upsert(
            store.pool(),
            &recipient,
            &endpoint,
            &p256dh,
            &auth,
            &alerts(true, false),
            None,
        )
        .await
        .expect("subscription");

        webpush::deliver_due(store.pool(), &test_vapid(), 100)
            .await
            .expect("deliver");
        let requests = requests.lock().expect("requests").clone();
        assert_eq!(requests.len(), 1, "one delivered push");
        let headers = &requests[0].headers;

        let ttl = headers
            .get("TTL")
            .and_then(|value| value.to_str().ok())
            .expect("a push service requires TTL");
        assert!(!ttl.trim().is_empty(), "TTL must carry a value");
        assert_eq!(
            headers
                .get("Content-Encoding")
                .and_then(|value| value.to_str().ok()),
            Some("aes128gcm"),
            "the body is RFC 8291 aes128gcm"
        );
        assert_eq!(
            headers
                .get("Content-Type")
                .and_then(|value| value.to_str().ok()),
            Some("application/octet-stream"),
            "an encrypted push body is opaque bytes"
        );

        let authorization = headers
            .get("Authorization")
            .and_then(|value| value.to_str().ok())
            .expect("a push service requires VAPID authorization");
        let (token, key) = vapid_parts(authorization);
        assert_eq!(
            key,
            test_vapid().public_key(),
            "k= is the instance's VAPID public key"
        );

        let claims = jwt_claims(token);
        let origin = endpoint
            .strip_suffix("/push")
            .expect("stub endpoint has a /push path");
        assert_eq!(
            claims["aud"].as_str(),
            Some(origin),
            "aud must be the endpoint's origin, not the full endpoint URL: {claims}"
        );
        assert_ne!(
            claims["aud"].as_str(),
            Some(endpoint.as_str()),
            "a full-URL audience is the common way push silently fails"
        );
        assert!(
            claims["exp"].as_u64().is_some_and(|exp| exp > 0),
            "the JWT carries an expiry: {claims}"
        );
        assert!(
            claims["sub"].as_str().is_some_and(|sub| !sub.is_empty()),
            "the JWT carries the instance's subject: {claims}"
        );
    })
    .await;
}

#[tokio::test]
async fn a_410_from_the_push_service_removes_the_subscription() {
    allow_loopback_stub();
    run_db_test(|store, _app| async move {
        let recipient = create_account(store.pool(), "push-delivery-gone").await;
        let actor = create_account(store.pool(), "push-delivery-gone-actor").await;
        social::notify_with_note(store.pool(), &recipient, "follow", &actor, None, None)
            .await
            .expect("notification");

        let (_, p256dh, auth) = browser_keys();
        let (gone, _bodies) = stub(StatusCode::GONE).await;
        push::upsert(
            store.pool(),
            &recipient,
            &gone,
            &p256dh,
            &auth,
            &alerts(false, true),
            None,
        )
        .await
        .expect("subscription");

        let report = webpush::deliver_due(store.pool(), &test_vapid(), 100)
            .await
            .expect("deliver");
        assert_eq!(report.removed, 1);
        assert!(
            push::list(store.pool(), &recipient)
                .await
                .expect("list")
                .is_empty(),
            "a 410 means the browser is gone and the row goes with it"
        );
    })
    .await;
}

#[tokio::test]
async fn ten_failures_retire_the_subscription() {
    allow_loopback_stub();
    run_db_test(|store, _app| async move {
        let recipient = create_account(store.pool(), "push-delivery-cap").await;
        let actor = create_account(store.pool(), "push-delivery-cap-actor").await;
        let (_, p256dh, auth) = browser_keys();
        let (dead, _bodies) = stub(StatusCode::INTERNAL_SERVER_ERROR).await;
        push::upsert(
            store.pool(),
            &recipient,
            &dead,
            &p256dh,
            &auth,
            &alerts(true, true),
            None,
        )
        .await
        .expect("subscription");

        for attempt in 1..=webpush::MAX_FAILURES {
            social::notify_with_note(
                store.pool(),
                &recipient,
                "mention",
                &actor,
                None,
                Some("retry"),
            )
            .await
            .expect("notification");
            webpush::deliver_due(store.pool(), &test_vapid(), 100)
                .await
                .expect("deliver");
            if attempt < webpush::MAX_FAILURES {
                let rows = push::list(store.pool(), &recipient).await.expect("list");
                assert_eq!(
                    rows.len(),
                    1,
                    "the row survives until the tenth failure (attempt {attempt})"
                );
            }
        }
        assert!(
            push::list(store.pool(), &recipient)
                .await
                .expect("list")
                .is_empty(),
            "the tenth failure drops the row"
        );
    })
    .await;
}

#[tokio::test]
async fn a_note_longer_than_one_record_is_shortened_before_encryption() {
    allow_loopback_stub();
    run_db_test(|store, _app| async move {
        let recipient = create_account(store.pool(), "push-delivery-long-note").await;
        let actor = create_account(store.pool(), "push-delivery-long-note-actor").await;
        let long_note = "a".repeat(webpush::MAX_PAYLOAD_BYTES + 512);
        social::notify_with_note(
            store.pool(),
            &recipient,
            "mention",
            &actor,
            None,
            Some(&long_note),
        )
        .await
        .expect("notification");

        let (secret, p256dh, auth) = browser_keys();
        let (endpoint, bodies) = stub(StatusCode::CREATED).await;
        push::upsert(
            store.pool(),
            &recipient,
            &endpoint,
            &p256dh,
            &auth,
            &alerts(true, false),
            None,
        )
        .await
        .expect("subscription");

        let report = webpush::deliver_due(store.pool(), &test_vapid(), 100)
            .await
            .expect("deliver");
        assert_eq!(report.sent, 1, "the oversized note is still delivered");
        let requests = bodies.lock().expect("requests").clone();
        assert_eq!(requests.len(), 1, "one delivered push");
        let body = &requests[0].body;
        assert!(
            body.len() <= 86 + webpush::MAX_PAYLOAD_BYTES + 1 + 16,
            "the encrypted body stays inside one record: {} bytes",
            body.len()
        );

        let plaintext = decrypt(&secret, &auth, body);
        assert!(
            plaintext.len() <= webpush::MAX_PAYLOAD_BYTES,
            "the encrypted payload stays below the record cap: {} bytes",
            plaintext.len()
        );
        let payload: Value = serde_json::from_slice(&plaintext).expect("payload JSON");
        let shortened = payload["body"].as_str().expect("body text");
        assert!(!shortened.is_empty(), "a shortened body keeps some text");
        assert!(
            shortened.len() < long_note.len(),
            "the body was shortened to fit: {} chars",
            shortened.len()
        );
    })
    .await;
}

#[tokio::test]
async fn a_redirect_to_loopback_is_not_followed() {
    allow_loopback_stub();
    run_db_test(|store, _app| async move {
        let recipient = create_account(store.pool(), "push-delivery-redirect").await;
        let actor = create_account(store.pool(), "push-delivery-redirect-actor").await;
        social::notify_with_note(store.pool(), &recipient, "follow", &actor, None, None)
            .await
            .expect("notification");

        let target_hits = Arc::new(AtomicUsize::new(0));
        let target_listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind redirect target");
        let target_address = target_listener
            .local_addr()
            .expect("redirect target address");
        let accepted = Arc::clone(&target_hits);
        tokio::spawn(async move {
            while let Ok((stream, _)) = target_listener.accept().await {
                accepted.fetch_add(1, Ordering::SeqCst);
                drop(stream);
            }
        });
        let target = format!("http://{target_address}/push");

        let redirect_hits = Arc::new(AtomicUsize::new(0));
        let counted = Arc::clone(&redirect_hits);
        let redirect_app = Router::new().route(
            "/push",
            post(move || {
                let counted = Arc::clone(&counted);
                let target = target.clone();
                async move {
                    counted.fetch_add(1, Ordering::SeqCst);
                    axum::response::Redirect::temporary(&target)
                }
            }),
        );
        let redirect_listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind redirect stub");
        let redirect_address = redirect_listener
            .local_addr()
            .expect("redirect stub address");
        tokio::spawn(async move {
            let _ = axum::serve(redirect_listener, redirect_app).await;
        });
        let endpoint = format!("http://{redirect_address}/push");

        let (_, p256dh, auth) = browser_keys();
        push::upsert(
            store.pool(),
            &recipient,
            &endpoint,
            &p256dh,
            &auth,
            &alerts(true, true),
            None,
        )
        .await
        .expect("subscription");

        let report = webpush::deliver_due(store.pool(), &test_vapid(), 100)
            .await
            .expect("deliver");
        assert_eq!(
            redirect_hits.load(Ordering::SeqCst),
            1,
            "the first hop must have been reached"
        );
        assert_eq!(
            target_hits.load(Ordering::SeqCst),
            0,
            "a redirect to loopback must not be followed"
        );
        assert_eq!(report.sent, 0);
        assert_eq!(report.failed, 1);
    })
    .await;
}
