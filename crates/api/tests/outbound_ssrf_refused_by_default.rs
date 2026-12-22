//! With no escape hatch configured, Web Push registration, Web Push delivery and outbound
//! federation delivery all refuse loopback, private and link-local endpoints before any
//! connection is opened.
//!
//! These live in their own test binary because `NODUS_ALLOW_INSECURE_PEERS` and
//! `NODUS_ALLOW_PRIVATE_HOSTS` are read once into process-wide caches; the tests that name
//! a loopback stub live in files of their own.

mod support;

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use axum::http::StatusCode;
use base64::Engine;
use p256::elliptic_curve::rand_core::{OsRng, RngCore};
use p256::{EncodedPoint, SecretKey};
use serde_json::{json, Value};
use sqlx::PgPool;

use nodus_server_api::push::MAX_SUBSCRIPTIONS_PER_ACCOUNT;
use nodus_server_api::state::AppState;
use nodus_server_api::webpush;
use nodus_server_store::accounts;
use nodus_server_store::push;
use nodus_server_store::social;

use support::{
    create_account, create_token, instance_config, json_of, run_db_test, send, test_vapid,
};

/// A throwaway keypair for the delivery test: signing only needs a real key, and a test
/// that shipped its own would still be signing with something no peer ever trusted.
const TEST_PRIVATE_KEY: &str = "\
-----BEGIN PRIVATE KEY-----\n\
MIIEvQIBADANBgkqhkiG9w0BAQEFAASCBKcwggSjAgEAAoIBAQCSI2vMOd4jjzdv\n\
OqnyqNI0mDuWtbI8FQMUnkjrchOqeGJwym94955BGCA/Tlu1jDIVfO40Rfx1Iere\n\
jGB3d8+Myt+db/dOHXEOkDN6DnM7v54vIKcT1CUQ77mNEueMeMWRQsyEiGqdliqZ\n\
sO4QFJUsSC6Jbx17qrdOSkYOmP/JVtaPBBobEV/1w/rNqlhWgwdB0DNWx1RuOKUb\n\
zpTSay0BfBOus4XF98syMWLkqci3n86tTG7mehc/y2/dTLnjmVpbR675TRp7CXjy\n\
SkWuXqW3ADbU+KQHGfpOuCH25TP1SZAjPs175le0PXxsF+K2Uo95I/QNmW6lf5Ww\n\
e/isyn99AgMBAAECggEAFcGJi4Pp8D1NXBUjC+naMX5LEMAdYsMgtvHBmrEHAHqf\n\
nSRmErTlLdJbqqZjEioRorql88j03Aif9gshVBKAJvkPmq6lO084GkTu2khLG3qx\n\
dVlVG6dE8A/gUyzx+oBYWVcqf2iXsWeTvAG9JKO2eZCIF78fvTNzIAgABK2pFt4f\n\
EU/eunCSDX1wPj0uVvIcf0XdS9bwt3VsQsdgAH6OBP8mM0kPCAsm1sT/Pc9L8WZY\n\
J45zpePfVDMdmQzsXWW1uPy7lxG2nd9x54JsT3RPO5blSQaKXR8wrVNnpL15ukvO\n\
Q7Bulv06gA7SZm35lt1ieOkM6PeqU9hmn5ptik87+QKBgQDJWMPt9X6pS+L+fxPo\n\
UyeXykxPSzLPvlBFBBIUICYC12C1gXAmZd9yuNN+xDDVWJEHhrIwfHwTN81x8EuU\n\
Upa8Jymrt9qrxWDRxBJppfyew0+bLp8YpBqNb/W/fJ7Vi/CRTD4rM4ZXVoV14MAm\n\
u3UlXhaqGjepYbFDyX/8p2mVlwKBgQC5zlJdB5eZNHdfveOLxSSGMCMXRT8AVG/O\n\
5rcGTltiSqWc+vUNGPvqONwCqiziEhWBtXs3QC5DNikCxE2+UYLcFzDETlbxWmHe\n\
FNQJHRhU3YYUKArYWCEV9G4dw5c9sHvO1jJx2B02MPBWuzEcW6jHrorIj0IgwzNp\n\
x3h2+P2+CwKBgClvggrDfch7XICBSGiETF6ZfDDJSfCkusIpP0sy/n+RMU7JD3pn\n\
dp+WV7f7ygztyBLjbmI6DBKsZjQvfm5MvMaFzLaRBIha+zzP+/YP+bf2e7h01Lru\n\
cqRuyQUaMVnDDcPpC9Y6KUhp/tcuZHzUERyai1GASboq558KpbMqBLmLAoGBAKGF\n\
LO44Kl4BUQCGpuca8pw//lE9Xf4gaK24vEQcG66/a2aidiHzpRJAaWlbm/bOd6mx\n\
JLKr9UtyKoaANYELhLFk63zLCSN4SXlwK77cbwlfJS4ifQMC4YgfWxY+sBvtbkMo\n\
yuNSVlqEgnky8wdO2tLy9SxR9M9cQTZkM2FhI9tvAoGAPP0iUPwESK6xNJxhrdEy\n\
1Xqp25TxWYcvTpnZ3UNZyIDrXqXRmx9OgTUmkPV4beIRQ3kG1m2d28GZFTeiMZ21\n\
m4EnFoyE8MFXyjHeuoWo05BewL0DayNAhzjQbbFW4gilW7ivHJ7lwlyMt79Ko3FX\n\
1/Lbpa+LJdioyMZEswXoDMA=\n\
-----END PRIVATE KEY-----";
const TEST_PUBLIC_KEY: &str = "\
-----BEGIN PUBLIC KEY-----\n\
MIIBIjANBgkqhkiG9w0BAQEFAAOCAQ8AMIIBCgKCAQEAkiNrzDneI483bzqp8qjS\n\
NJg7lrWyPBUDFJ5I63ITqnhicMpvePeeQRggP05btYwyFXzuNEX8dSHq3oxgd3fP\n\
jMrfnW/3Th1xDpAzeg5zO7+eLyCnE9QlEO+5jRLnjHjFkULMhIhqnZYqmbDuEBSV\n\
LEguiW8de6q3TkpGDpj/yVbWjwQaGxFf9cP6zapYVoMHQdAzVsdUbjilG86U0mst\n\
AXwTrrOFxffLMjFi5KnIt5/OrUxu5noXP8tv3Uy545laW0eu+U0aewl48kpFrl6l\n\
twA21PikBxn6Trgh9uUz9UmQIz7Ne+ZXtD18bBfitlKPeSP0DZlupX+VsHv4rMp/\n\
fQIDAQAB\n\
-----END PUBLIC KEY-----";

fn assert_default_guard() {
    for name in ["NODUS_ALLOW_INSECURE_PEERS", "NODUS_ALLOW_PRIVATE_HOSTS"] {
        assert!(
            std::env::var(name).map_or(true, |value| value.trim().is_empty()),
            "{name} must be unset for the default-refusal tests"
        );
    }
}

fn b64(bytes: &[u8]) -> String {
    base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(bytes)
}

fn browser_keys() -> (String, String) {
    let secret = SecretKey::random(&mut OsRng);
    let public = EncodedPoint::from(secret.public_key()).as_bytes().to_vec();
    let mut auth = [0u8; 16];
    OsRng.fill_bytes(&mut auth);
    (b64(&public), b64(&auth))
}

fn subscription_body(endpoint: &str, p256dh: &str, auth: &str) -> Value {
    json!({
        "subscription": {
            "endpoint": endpoint,
            "keys": { "p256dh": p256dh, "auth": auth }
        },
        "data": { "alerts": { "mention": true } }
    })
}

/// A raw TCP listener that counts every accepted connection. It answers no HTTP, so any
/// accepted connection is evidence that a request was attempted.
async fn counting_listener() -> (std::net::SocketAddr, Arc<AtomicUsize>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind counting listener");
    let address = listener.local_addr().expect("listener address");
    let hits = Arc::new(AtomicUsize::new(0));
    let accepted = Arc::clone(&hits);
    tokio::spawn(async move {
        while let Ok((stream, _)) = listener.accept().await {
            accepted.fetch_add(1, Ordering::SeqCst);
            drop(stream);
        }
    });
    (address, hits)
}

async fn signing_account(pool: &PgPool, label: &str) -> String {
    let id = create_account(pool, label).await;
    let username: String = sqlx::query_scalar("SELECT username FROM account WHERE id = $1")
        .bind(&id)
        .fetch_one(pool)
        .await
        .expect("username");
    accounts::set_actor_identity(
        pool,
        &id,
        &format!("https://social.test/users/{username}"),
        TEST_PUBLIC_KEY,
        TEST_PRIVATE_KEY,
        "https://social.test/inbox",
        None,
    )
    .await
    .expect("actor identity");
    id
}

#[tokio::test]
async fn push_registration_rejects_non_public_endpoints_before_storing() {
    assert_default_guard();
    run_db_test(|store, app| async move {
        let account = create_account(store.pool(), "ssrf-push-register").await;
        let token = create_token(store.pool(), &account, &["push"]).await;
        let (p256dh, auth) = browser_keys();

        for endpoint in [
            "http://127.0.0.1/push",
            "https://127.0.0.1/push",
            "https://169.254.169.254/push",
            "https://10.0.0.1/push",
            "https://192.168.1.5/push",
            "https://[fe80::1]/push",
            "https://localhost/push",
            "http://push.example/push",
            "ftp://push.example/push",
            "https://user:pass@push.example/push",
            "",
        ] {
            let (status, body) = send(
                &app,
                &token,
                "POST",
                "/api/v1/push/subscription",
                Some(subscription_body(endpoint, &p256dh, &auth)),
            )
            .await;
            assert_eq!(
                status,
                StatusCode::UNPROCESSABLE_ENTITY,
                "{endpoint:?} must be refused at registration: {body}"
            );
        }
        let rows: i64 =
            sqlx::query_scalar("SELECT count(*) FROM push_subscription WHERE account_id = $1")
                .bind(&account)
                .fetch_one(store.pool())
                .await
                .expect("count subscriptions");
        assert_eq!(rows, 0, "no refused endpoint may be stored");

        let (status, body) = send(
            &app,
            &token,
            "POST",
            "/api/v1/push/subscription",
            Some(subscription_body(
                "https://push.example/valid",
                &p256dh,
                &auth,
            )),
        )
        .await;
        assert_eq!(
            status,
            StatusCode::OK,
            "a public HTTPS endpoint works: {body}"
        );
        assert_eq!(json_of(&body)["endpoint"], "https://push.example/valid");
    })
    .await;
}

#[tokio::test]
async fn push_registration_caps_subscriptions_per_account() {
    assert_default_guard();
    run_db_test(|store, app| async move {
        let account = create_account(store.pool(), "ssrf-push-cap").await;
        let token = create_token(store.pool(), &account, &["push"]).await;
        let (p256dh, auth) = browser_keys();

        for index in 0..MAX_SUBSCRIPTIONS_PER_ACCOUNT {
            let endpoint = format!("https://push.example/device-{index}");
            let (status, body) = send(
                &app,
                &token,
                "POST",
                "/api/v1/push/subscription",
                Some(subscription_body(&endpoint, &p256dh, &auth)),
            )
            .await;
            assert_eq!(status, StatusCode::OK, "{endpoint}: {body}");
        }

        let overflow = "https://push.example/overflow";
        let (status, body) = send(
            &app,
            &token,
            "POST",
            "/api/v1/push/subscription",
            Some(subscription_body(overflow, &p256dh, &auth)),
        )
        .await;
        assert_eq!(
            status,
            StatusCode::UNPROCESSABLE_ENTITY,
            "the cap must refuse a new endpoint: {body}"
        );
        assert!(
            body.contains(&MAX_SUBSCRIPTIONS_PER_ACCOUNT.to_string()),
            "the refusal names the cap: {body}"
        );

        let (status, body) = send(
            &app,
            &token,
            "POST",
            "/api/v1/push/subscription",
            Some(subscription_body(
                "https://push.example/device-0",
                &p256dh,
                &auth,
            )),
        )
        .await;
        assert_eq!(
            status,
            StatusCode::OK,
            "updating an existing endpoint at the cap is still an update: {body}"
        );

        let rows: i64 =
            sqlx::query_scalar("SELECT count(*) FROM push_subscription WHERE account_id = $1")
                .bind(&account)
                .fetch_one(store.pool())
                .await
                .expect("count subscriptions");
        assert_eq!(
            usize::try_from(rows).expect("subscription count"),
            MAX_SUBSCRIPTIONS_PER_ACCOUNT
        );
    })
    .await;
}

#[tokio::test]
async fn webpush_delivery_refuses_non_public_endpoints_before_connecting() {
    assert_default_guard();
    run_db_test(|store, _app| async move {
        let recipient = create_account(store.pool(), "ssrf-push-deliver").await;
        let actor = create_account(store.pool(), "ssrf-push-deliver-actor").await;
        social::notify_with_note(store.pool(), &recipient, "follow", &actor, None, None)
            .await
            .expect("notification");

        let (address, hits) = counting_listener().await;
        let endpoints = [
            format!("http://{address}/push"),
            format!("https://{address}/push"),
            format!("http://localhost:{}/push", address.port()),
            "https://169.254.169.254/push".to_owned(),
            "https://10.0.0.1/push".to_owned(),
            "https://[fe80::1]/push".to_owned(),
        ];
        let (p256dh, auth) = browser_keys();
        for endpoint in &endpoints {
            push::upsert(
                store.pool(),
                &recipient,
                endpoint,
                &p256dh,
                &auth,
                &json!({ "follow": true }),
                None,
            )
            .await
            .expect("subscription");
        }

        let report = webpush::deliver_due(store.pool(), &test_vapid(), 100)
            .await
            .expect("deliver");
        assert_eq!(report.sent, 0);
        assert_eq!(report.failed, endpoints.len());
        assert_eq!(report.removed, 0);
        assert_eq!(
            hits.load(Ordering::SeqCst),
            0,
            "no socket may be opened to a non-public address"
        );

        let rows = push::list(store.pool(), &recipient).await.expect("list");
        assert_eq!(rows.len(), endpoints.len());
        assert!(
            rows.iter().all(|row| row.failure_count == 1),
            "each refused endpoint is counted once: {rows:?}"
        );
    })
    .await;
}

#[tokio::test]
async fn outbox_delivery_refuses_non_public_inboxes_before_connecting() {
    assert_default_guard();
    run_db_test(|store, _app| async move {
        let pool = store.pool().clone();
        let author = signing_account(&pool, "ssrf-outbox-author").await;
        let state = AppState::new(store.clone(), instance_config());

        let (address, hits) = counting_listener().await;
        let inboxes = [
            format!("http://{address}/inbox"),
            format!("https://{address}/inbox"),
            "https://169.254.169.254/inbox".to_owned(),
            "https://10.0.0.1/inbox".to_owned(),
            "https://192.168.1.5/inbox".to_owned(),
            "https://[fe80::1]/inbox".to_owned(),
            "https://localhost/inbox".to_owned(),
        ];
        for (index, inbox) in inboxes.iter().enumerate() {
            let activity = json!({
                "id": format!("https://social.test/users/x#ssrf/{index}"),
                "type": "Follow",
                "actor": "https://social.test/users/x",
                "object": format!("https://remote.test/users/{index}"),
            });
            nodus_server_store::delivery::enqueue(
                &pool,
                &author,
                &activity,
                std::slice::from_ref(inbox),
            )
            .await
            .expect("enqueue");
            assert!(nodus_server_api::outbox::deliver_once(&state)
                .await
                .expect("delivery"));

            let (delivery_state, attempts, status, error, delivered_at): (
                String,
                i32,
                Option<i32>,
                Option<String>,
                Option<chrono::DateTime<chrono::Utc>>,
            ) = sqlx::query_as(
                "SELECT state, attempts, last_status_code, last_error, delivered_at \
                   FROM federation_delivery WHERE inbox_url = $1",
            )
            .bind(inbox)
            .fetch_one(&pool)
            .await
            .expect("delivery row");
            assert_eq!(delivery_state, "failed", "{inbox}");
            assert_eq!(attempts, 1, "{inbox}");
            assert_eq!(status, None, "{inbox}: no peer answered");
            assert!(delivered_at.is_none(), "{inbox}");
            let error = error.expect("kept error");
            let expected = if inbox.starts_with("http://") {
                "only https URLs can be fetched"
            } else {
                "not reachable from here"
            };
            assert!(
                error.contains(expected),
                "{inbox} refused with {error:?}, expected {expected:?}"
            );
        }
        assert_eq!(
            hits.load(Ordering::SeqCst),
            0,
            "no socket may be opened to a non-public inbox"
        );
    })
    .await;
}
