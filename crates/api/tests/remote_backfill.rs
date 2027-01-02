//! The profile read of a remote account this instance has never fetched.
//!
//! A remote account row only holds what arrived with an activity: a note, an actor
//! document, no counts and no outbox. These tests drive a real listener on a named loopback
//! peer — the same escape hatch `insecure_peers` uses — so the assertions are about the
//! documents a profile load actually reads and the row it leaves behind, not about a mock.
//!
//! The outbox *ingest* cannot be driven through `localhost.localdomain`:
//! `activitypub::validate_remote_url` refuses that host (it ends in `.localdomain`), so a
//! note served from it is refused by the inbound gate before it is stored. Cursor-based
//! Misskey note paging uses the `localhost.youtube.com` loopback alias instead, which the
//! inbound URL gate accepts; what a stored outbox page becomes is covered by the store's
//! `remote_backfill` tests and the existing `ingest_note` contract tests.

mod support;

#[path = "remote_backfill/misskey_notes_peer.rs"]
mod misskey_notes_peer;
#[path = "remote_backfill/outbox_peer.rs"]
mod outbox_peer;

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Once};
use std::time::Duration;

use axum::body::Body;
use axum::extract::State;
use axum::http::{header, HeaderMap, Request, StatusCode};
use axum::routing::{get, post};
use axum::{Json, Router};
use chrono::Utc;
use http_body_util::BodyExt;
use serde_json::{json, Value};
use sqlx::PgPool;
use tokio::net::TcpListener;
use tower::ServiceExt;

use misskey_notes_peer::start_notes_peer;
use nodus_server_api::remote_budget::RemoteBudgetConfig;
use nodus_server_store::accounts::{self, RemoteAccount, RemoteBackfill};
use nodus_server_store::statuses::{self, NewRemoteStatus};
use outbox_peer::{announce, announce_embedded, start_gated_outbox_peer, start_outbox_peer};
use support::{
    create_account, create_token, json_of, run_db_test, run_db_test_with_budget, send_anon,
};

/// The peer name the tests allow: a dot, a name, and an `/etc/hosts` alias for loopback.
const PEER: &str = "localhost.localdomain";
/// A loopback alias whose hostname is not rejected by the inbound URL gate, so a
/// Misskey note fetched from it can be stored through the ordinary ingest path.
const NOTES_PEER: &str = "localhost.youtube.com";

/// Names the peer for the outbound guard, once per test binary and before any request.
///
/// Both variables are read into a process-wide cache the first time the outbound client is
/// built, so every test here calls this first — a test that ran earlier without it would
/// freeze an empty allowlist for the whole binary.
fn allow_peer() {
    static ALLOW: Once = Once::new();
    ALLOW.call_once(|| {
        std::env::set_var("NODUS_ALLOW_INSECURE_PEERS", format!("{PEER},{NOTES_PEER}"));
        std::env::set_var("NODUS_ALLOW_PRIVATE_HOSTS", format!("{PEER},{NOTES_PEER}"));
    });
}

#[derive(Clone)]
struct Peer {
    /// `http://localhost.localdomain:PORT`, the origin every document is built from.
    base: String,
    /// How many times the actor document was read, so the throttle can be asserted.
    actor_reads: Arc<AtomicUsize>,
}

async fn start_peer() -> (String, Arc<AtomicUsize>) {
    let listener = TcpListener::bind((PEER, 0))
        .await
        .expect("bind the peer listener");
    let port = listener.local_addr().expect("peer address").port();
    let base = format!("http://{PEER}:{port}");
    let actor_reads = Arc::new(AtomicUsize::new(0));
    let app = Router::new()
        .route("/users/alice", get(actor))
        .route("/users/misskey", get(misskey_actor))
        .route("/api/users/show", post(misskey_show_user))
        .route("/users/alice/followers", get(followers))
        .route("/users/alice/following", get(following))
        .route("/users/alice/outbox", get(outbox))
        .route("/users/pinner", get(pinner_actor))
        .route("/users/mkpinner", get(misskey_pinner_actor))
        .route("/users/pinner/followers", get(empty_collection))
        .route("/users/pinner/following", get(empty_collection))
        .route("/users/pinner/outbox", get(empty_collection))
        .route("/users/mkpinner/followers", get(empty_collection))
        .route("/users/mkpinner/following", get(empty_collection))
        .route("/users/mkpinner/outbox", get(empty_collection))
        .route("/users/pinner/collections/featured", get(pinner_featured))
        .with_state(Peer {
            base: base.clone(),
            actor_reads: Arc::clone(&actor_reads),
        });
    tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    (base, actor_reads)
}

async fn actor(State(peer): State<Peer>) -> Json<Value> {
    peer.actor_reads.fetch_add(1, Ordering::SeqCst);
    Json(json!({
        "id": format!("{}/users/alice", peer.base),
        "type": "Person",
        "preferredUsername": "alice",
        "name": "Alice :nsfw:",
        "summary": "<p>Hello from the peer :nsfw:</p>",
        "inbox": format!("{}/users/alice/inbox", peer.base),
        "icon": {
            "type": "Image",
            "url": "https://cdn.remote.test/avatar.png",
            "blurhash": "LEHV6nWB2yk8pyo0adR*.7kCMdnj"
        },
        "image": {
            "type": "Image",
            "url": "https://cdn.remote.test/banner.png",
            "blurhash": "L6PZfSi_.AyE_3t7t7R**0o#DgR4"
        },
        "followers": format!("{}/users/alice/followers", peer.base),
        "following": format!("{}/users/alice/following", peer.base),
        "outbox": format!("{}/users/alice/outbox", peer.base),
        "attachment": [
            { "type": "PropertyValue", "name": "FANBOX", "value": "https://example.test/fanbox" }
        ],
        "tag": [
            { "type": "Emoji", "name": ":nsfw:", "icon": { "type": "Image", "url": "https://cdn.remote.test/emoji/nsfw.png" } }
        ],
        "publicKey": { "publicKeyPem": "-----BEGIN PUBLIC KEY-----\n" }
    }))
}

async fn misskey_actor(State(peer): State<Peer>) -> Json<Value> {
    Json(json!({
        "id": format!("{}/users/misskey", peer.base),
        "type": "Person",
        "preferredUsername": "misskey",
        "name": "Misskey User",
        "summary": "<p>Hello from Misskey</p>",
        "inbox": format!("{}/users/misskey/inbox", peer.base),
        "followers": format!("{}/users/misskey/followers", peer.base),
        "following": format!("{}/users/misskey/following", peer.base),
        "outbox": format!("{}/users/misskey/outbox", peer.base),
        "attachment": [
            { "type": "PropertyValue", "name": "FANBOX", "value": "https://example.test/fanbox" }
        ],
        "_misskey_theme": "dark",
        "publicKey": { "publicKeyPem": "-----BEGIN PUBLIC KEY-----\n" }
    }))
}

async fn pinner_actor(State(peer): State<Peer>) -> Json<Value> {
    Json(json!({
        "id": format!("{}/users/pinner", peer.base),
        "type": "Person",
        "preferredUsername": "pinner",
        "name": "Pinner",
        "summary": "<p>Pins</p>",
        "inbox": format!("{}/users/pinner/inbox", peer.base),
        "followers": format!("{}/users/pinner/followers", peer.base),
        "following": format!("{}/users/pinner/following", peer.base),
        "outbox": format!("{}/users/pinner/outbox", peer.base),
        "featured": format!("{}/users/pinner/collections/featured", peer.base),
        "publicKey": { "publicKeyPem": "-----BEGIN PUBLIC KEY-----\n" }
    }))
}

async fn pinner_featured(State(peer): State<Peer>) -> Json<Value> {
    Json(json!({
        "id": format!("{}/users/pinner/collections/featured", peer.base),
        "type": "OrderedCollection",
        "first": {
            "id": format!("{}/users/pinner/collections/featured?page=1", peer.base),
            "type": "OrderedCollectionPage",
            "orderedItems": [
                format!("{}/notes/pinned-1", peer.base),
                { "id": format!("{}/notes/pinned-2", peer.base), "type": "Note" },
                "https://elsewhere.test/notes/foreign"
            ]
        }
    }))
}

async fn misskey_pinner_actor(State(peer): State<Peer>) -> Json<Value> {
    Json(json!({
        "id": format!("{}/users/mkpinner", peer.base),
        "type": "Person",
        "preferredUsername": "mkpinner",
        "name": "Misskey Pinner",
        "summary": "<p>Misskey pins</p>",
        "inbox": format!("{}/users/mkpinner/inbox", peer.base),
        "followers": format!("{}/users/mkpinner/followers", peer.base),
        "following": format!("{}/users/mkpinner/following", peer.base),
        "outbox": format!("{}/users/mkpinner/outbox", peer.base),
        "_misskey_theme": "dark",
        "publicKey": { "publicKeyPem": "-----BEGIN PUBLIC KEY-----\n" }
    }))
}

async fn empty_collection() -> Json<Value> {
    Json(json!({ "type": "OrderedCollection", "totalItems": 0 }))
}

async fn misskey_show_user(State(peer): State<Peer>, Json(body): Json<Value>) -> Json<Value> {
    if body.get("username").and_then(Value::as_str) == Some("mkpinner") {
        return Json(json!({
            "username": "mkpinner",
            "host": null,
            "pinnedNotes": [
                {
                    "id": "mk-1",
                    "uri": format!("{}/notes/mk-1", peer.base),
                    "text": "pinned misskey note",
                    "createdAt": "2026-01-01T00:00:00Z",
                    "emojis": { "blob": "https://cdn.remote.test/emoji/blob.png" },
                    "user": { "id": "mkpinner", "host": null }
                },
                {
                    "id": "mk-2",
                    "uri": format!("{}/notes/mk-2", peer.base),
                    "text": "second pinned note",
                    "user": { "id": "mkpinner", "host": null }
                }
            ]
        }));
    }
    Json(json!({
        "username": "misskey",
        "host": null,
        "description": "Coffee & <tea>",
        "lang": "ja-JP",
        "location": "Tokyo",
        "birthday": "2000-01-01",
        "avatarBlurhash": "LEHV6nWB2yk8pyo0adR*.7kCMdnj",
        "bannerBlurhash": "L6PZfSi_.AyE_3t7t7R**0o#DgR4",
        "followersCount": 12,
        "followingCount": 34,
        "notesCount": 1_006,
        "fields": [
            { "name": "FANBOX", "value": "https://example.test/fanbox" }
        ],
        "roles": [
            {
                "id": "9ddb0r6efm",
                "name": "1年生",
                "color": null,
                "iconUrl": null,
                "description": "Misskey.ioを使い始めて0年経過",
                "displayOrder": 0
            },
            {
                "id": "member",
                "name": "Member",
                "color": "#abc",
                "iconUrl": "javascript:alert(1)",
                "description": "plain",
                "displayOrder": 1
            }
        ],
        "badgeRoles": [
            {
                "id": "9ddb0r6efm",
                "name": "1年生",
                "color": null,
                "iconUrl": null,
                "description": "Misskey.ioを使い始めて0年経過",
                "displayOrder": 0
            }
        ]
    }))
}

async fn followers(State(peer): State<Peer>) -> Json<Value> {
    Json(json!({
        "id": format!("{}/users/alice/followers", peer.base),
        "type": "OrderedCollection",
        "totalItems": 12
    }))
}

async fn following(State(peer): State<Peer>) -> Json<Value> {
    Json(json!({
        "id": format!("{}/users/alice/following", peer.base),
        "type": "OrderedCollection",
        "totalItems": 34
    }))
}

async fn outbox(State(peer): State<Peer>) -> Json<Value> {
    Json(json!({
        "id": format!("{}/users/alice/outbox", peer.base),
        "type": "OrderedCollection",
        "totalItems": 1_006
    }))
}

/// A boosted note this instance already holds, so the boost needs no outbound fetch.
async fn seed_original(pool: &PgPool, uri: &str) {
    let author = seed_remote(pool, "https://origin.test/users/bob", "origin.test", "bob").await;
    statuses::upsert_remote(
        pool,
        &NewRemoteStatus {
            id: uri,
            account_id: &author,
            uri,
            content: "original",
            content_html: "<p>original</p>",
            spoiler_text: "",
            sensitive: false,
            visibility: "public",
            in_reply_to_id: None,
            in_reply_to_account_id: None,
            created_at: Utc::now(),
            language: None,
        },
    )
    .await
    .expect("store the boosted note");
}

async fn seed_peer_note(pool: &PgPool, account_id: &str, uri: &str) -> statuses::StatusRow {
    statuses::upsert_remote(
        pool,
        &NewRemoteStatus {
            id: uri,
            account_id,
            uri,
            content: "pinned candidate",
            content_html: "<p>pinned candidate</p>",
            spoiler_text: "",
            sensitive: false,
            visibility: "public",
            in_reply_to_id: None,
            in_reply_to_account_id: None,
            created_at: Utc::now(),
            language: None,
        },
    )
    .await
    .expect("seed peer note")
}

async fn seed_remote(pool: &PgPool, uri: &str, domain: &str, username: &str) -> String {
    accounts::upsert_remote(
        pool,
        &RemoteAccount {
            uri,
            username,
            domain,
            display_name: username,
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
    .expect("seed remote actor")
    .id
}

async fn send_with_headers(
    app: &Router,
    method: &str,
    uri: &str,
    token: Option<&str>,
) -> (StatusCode, HeaderMap, String) {
    let mut builder = Request::builder().method(method).uri(uri);
    if let Some(token) = token {
        builder = builder.header(header::AUTHORIZATION, format!("Bearer {token}"));
    }
    let request = builder.body(Body::empty()).expect("request");
    let response = app.clone().oneshot(request).await.expect("router response");
    let status = response.status();
    let headers = response.headers().clone();
    let bytes = response
        .into_body()
        .collect()
        .await
        .expect("body")
        .to_bytes();
    (
        status,
        headers,
        String::from_utf8_lossy(&bytes).into_owned(),
    )
}

fn header_value<'a>(headers: &'a HeaderMap, name: &str) -> Option<&'a str> {
    headers.get(name).and_then(|value| value.to_str().ok())
}

fn link_target(headers: &HeaderMap) -> Option<String> {
    let link = header_value(headers, "link")?;
    let start = link.find('<')? + 1;
    let end = link.find('>')?;
    Some(link[start..end].to_owned())
}

/// Polls the account row until `ready` holds; fails with the last row when it does not.
async fn wait_for_account(
    store: &nodus_server_store::Store,
    id: &str,
    what: &str,
    ready: impl Fn(&accounts::AccountRow) -> bool,
) -> accounts::AccountRow {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(8);
    loop {
        let row = store
            .account(id)
            .await
            .expect("read account")
            .expect("account row");
        if ready(&row) {
            return row;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for {what}; account is {row:?}"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

async fn wait_for_stored_statuses(pool: &PgPool, account_id: &str, expected: i64) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(8);
    loop {
        let count: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM status WHERE account_id = $1 AND deleted_at IS NULL",
        )
        .bind(account_id)
        .fetch_one(pool)
        .await
        .expect("count stored statuses");
        if count >= expected {
            return;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for {expected} stored statuses, have {count}"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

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
async fn a_remote_profile_is_filled_in_from_its_own_instance() {
    allow_peer();
    let (base, actor_reads) = start_peer().await;
    run_db_test(move |store, app| async move {
        let pool = store.pool();
        let uri = format!("{base}/users/alice");
        let id = seed_remote(pool, &uri, PEER, "alice").await;

        let (status, body) = send_anon(&app, "GET", &format!("/api/v1/accounts/{id}")).await;
        assert_eq!(status.as_u16(), 200, "account read: {body}");
        let account = json_of(&body);
        assert_eq!(account["followers_count"], 12);
        assert_eq!(account["following_count"], 34);
        assert_eq!(
            account["statuses_count"], 1_006,
            "the peer's total, not the 0 rows this instance holds"
        );
        assert_eq!(account["fields"][0]["name"], "FANBOX");
        assert_eq!(account["fields"][0]["verified_at"], Value::Null);
        assert_eq!(
            account["roles"],
            json!([]),
            "a Mastodon actor keeps no roles"
        );
        assert_eq!(account["avatar_blurhash"], "LEHV6nWB2yk8pyo0adR*.7kCMdnj");
        assert_eq!(account["banner_blurhash"], "L6PZfSi_.AyE_3t7t7R**0o#DgR4");
        assert!(
            account["language"].is_null(),
            "an actor without language details keeps the key null: {account}"
        );
        assert!(account["location"].is_null());
        assert!(account["birthday"].is_null());
        assert_eq!(account["display_name"], "Alice :nsfw:");
        assert_eq!(
            account["emojis"][0]["shortcode"],
            format!("nsfw@{PEER}"),
            "the DTO qualifies a custom emoji with the host that serves it"
        );
        assert_eq!(
            account["emojis"][0]["url"],
            "https://cdn.remote.test/emoji/nsfw.png"
        );
        assert_eq!(
            account["emojis"][0]["static_url"],
            "https://cdn.remote.test/emoji/nsfw.png"
        );
        assert_eq!(account["emojis"][0]["visible_in_picker"], true);
        assert!(
            account["note"]
                .as_str()
                .is_some_and(|note| note.contains("Hello from the peer")),
            "bio: {}",
            account["note"]
        );
        assert!(
            account["note"]
                .as_str()
                .is_some_and(|note| note.contains(":nsfw:")),
            "the bio keeps the shortcode alongside the emoji list: {}",
            account["note"]
        );
        let stored = store
            .account(&id)
            .await
            .expect("read account")
            .expect("row");
        assert_eq!(stored.statuses_count, 0, "no post arrived here yet");
        assert_eq!(stored.remote_followers_count, Some(12));

        // A second read inside the TTL answers from the stored row, without asking the
        // peer again: a busy profile costs one fetch per window, not one per view.
        let (status, body) = send_anon(&app, "GET", &format!("/api/v1/accounts/{id}")).await;
        assert_eq!(status.as_u16(), 200, "second account read: {body}");
        assert_eq!(json_of(&body)["followers_count"], 12);
        assert_eq!(
            actor_reads.load(Ordering::SeqCst),
            1,
            "the actor document is read once per TTL"
        );
    })
    .await;
}

#[tokio::test]
async fn a_misskey_profile_backfill_stores_and_emits_roles_with_badges() {
    allow_peer();
    let (base, _actor_reads) = start_peer().await;
    run_db_test(move |store, app| async move {
        let pool = store.pool();
        let uri = format!("{base}/users/misskey");
        let id = seed_remote(pool, &uri, PEER, "misskey").await;

        let (status, body) = send_anon(&app, "GET", &format!("/api/v1/accounts/{id}")).await;
        assert_eq!(status.as_u16(), 200, "account read: {body}");
        let account = json_of(&body);
        assert_eq!(account["followers_count"], 12);
        assert_eq!(account["following_count"], 34);
        assert_eq!(account["statuses_count"], 1_006);
        assert_eq!(account["language"], "ja-JP");
        assert_eq!(account["location"], "Tokyo");
        assert_eq!(account["birthday"], "2000-01-01");
        assert_eq!(account["avatar_blurhash"], "LEHV6nWB2yk8pyo0adR*.7kCMdnj");
        assert_eq!(account["banner_blurhash"], "L6PZfSi_.AyE_3t7t7R**0o#DgR4");
        assert_eq!(
            account["roles"],
            json!([
                {
                    "name": "1年生",
                    "color": null,
                    "icon_url": null,
                    "description": "Misskey.ioを使い始めて0年経過",
                    "badge": true
                },
                {
                    "name": "Member",
                    "color": "#abc",
                    "icon_url": null,
                    "description": "plain",
                    "badge": false
                }
            ])
        );
        let stored = store
            .account(&id)
            .await
            .expect("read account")
            .expect("row");
        assert_eq!(stored.roles, account["roles"]);
        assert_eq!(stored.language.as_deref(), Some("ja-JP"));
        assert_eq!(stored.location.as_deref(), Some("Tokyo"));
        assert_eq!(stored.birthday.as_deref(), Some("2000-01-01"));
        assert_eq!(
            stored.avatar_blurhash.as_deref(),
            Some("LEHV6nWB2yk8pyo0adR*.7kCMdnj")
        );
        assert_eq!(
            stored.banner_blurhash.as_deref(),
            Some("L6PZfSi_.AyE_3t7t7R**0o#DgR4")
        );
    })
    .await;
}

#[tokio::test]
async fn remote_featured_and_misskey_pinned_notes_are_stored_as_pins() {
    allow_peer();
    let (base, _actor_reads) = start_peer().await;
    let budget = RemoteBudgetConfig {
        per_host_per_minute: 1_000,
        per_host_burst: 100,
        global_per_minute: 1_000,
        global_burst: 200,
        ..RemoteBudgetConfig::default()
    };
    run_db_test_with_budget(budget, move |store, _state, app| async move {
        let pool = store.pool();

        // ActivityPub/Mastodon: the actor's `featured` collection names its pinned notes.
        let pinner = seed_remote(pool, &format!("{base}/users/pinner"), PEER, "pinner").await;
        let pinned_one = seed_peer_note(pool, &pinner, &format!("{base}/notes/pinned-1")).await;
        let pinned_two = seed_peer_note(pool, &pinner, &format!("{base}/notes/pinned-2")).await;
        let unpinned = seed_peer_note(pool, &pinner, &format!("{base}/notes/unpinned")).await;

        let (status, body) = send_anon(&app, "GET", &format!("/api/v1/accounts/{pinner}")).await;
        assert_eq!(status.as_u16(), 200, "account read: {body}");
        let (status, body) = send_anon(
            &app,
            "GET",
            &format!("/api/v1/accounts/{pinner}/statuses?pinned=true"),
        )
        .await;
        assert_eq!(status.as_u16(), 200, "featured pinned page: {body}");
        let listed = json_of(&body);
        let mut ids: Vec<String> = listed
            .as_array()
            .expect("array of pinned statuses")
            .iter()
            .map(|item| {
                assert_eq!(item["pinned"], true, "{item}");
                item["id"].as_str().expect("status id").to_owned()
            })
            .collect();
        ids.sort();
        let mut expected = vec![pinned_one.id.clone(), pinned_two.id.clone()];
        expected.sort();
        assert_eq!(ids, expected, "the featured notes are the pinned page");
        assert!(statuses::by_id(pool, &unpinned.id)
            .await
            .expect("read unpinned")
            .expect("status exists")
            .pinned_at
            .is_none());

        // Misskey: `users/show` publishes `pinnedNotes` with expanded note objects.
        let mkpinner = seed_remote(pool, &format!("{base}/users/mkpinner"), PEER, "mkpinner").await;
        let mk_one = seed_peer_note(pool, &mkpinner, &format!("{base}/notes/mk-1")).await;
        let mk_two = seed_peer_note(pool, &mkpinner, &format!("{base}/notes/mk-2")).await;
        let mk_other = seed_peer_note(pool, &mkpinner, &format!("{base}/notes/mk-3")).await;

        let (status, body) = send_anon(&app, "GET", &format!("/api/v1/accounts/{mkpinner}")).await;
        assert_eq!(status.as_u16(), 200, "misskey account read: {body}");
        let (status, body) = send_anon(
            &app,
            "GET",
            &format!("/api/v1/accounts/{mkpinner}/statuses?pinned=true"),
        )
        .await;
        assert_eq!(status.as_u16(), 200, "misskey pinned page: {body}");
        let listed = json_of(&body);
        let mut ids: Vec<String> = listed
            .as_array()
            .expect("array of pinned statuses")
            .iter()
            .map(|item| {
                assert_eq!(item["pinned"], true, "{item}");
                item["id"].as_str().expect("status id").to_owned()
            })
            .collect();
        ids.sort();
        let mut expected = vec![mk_one.id.clone(), mk_two.id.clone()];
        expected.sort();
        assert_eq!(
            ids, expected,
            "the Misskey pinned notes are the pinned page"
        );
        assert!(statuses::by_id(pool, &mk_other.id)
            .await
            .expect("read unpinned")
            .expect("status exists")
            .pinned_at
            .is_none());
    })
    .await;
}

#[tokio::test]
async fn a_local_account_has_no_roles() {
    run_db_test(|store, app| async move {
        let id = create_account(store.pool(), "noroles").await;
        let (status, body) = send_anon(&app, "GET", &format!("/api/v1/accounts/{id}")).await;
        assert_eq!(status.as_u16(), 200, "account read: {body}");
        let account = json_of(&body);
        assert_eq!(account["roles"], json!([]));
        assert!(account["language"].is_null());
        assert!(account["location"].is_null());
        assert!(account["birthday"].is_null());
        assert!(account["avatar_blurhash"].is_null());
        assert!(account["banner_blurhash"].is_null());
    })
    .await;
}

#[tokio::test]
async fn a_remote_profile_that_cannot_be_reached_reports_instead_of_showing_none() {
    allow_peer();
    run_db_test(|store, app| async move {
        let pool = store.pool();
        // `.invalid` is reserved by RFC 2606: it never resolves, so this reads as a peer
        // that is down without reaching the network.
        let id = seed_remote(
            pool,
            "https://unreachable.invalid/users/carol",
            "unreachable.invalid",
            "carol",
        )
        .await;
        // The counts a profile already learned: 42 posts the reader cannot be shown.
        accounts::save_remote_backfill(
            pool,
            &id,
            &RemoteBackfill {
                statuses_count: Some(42),
                ..RemoteBackfill::default()
            },
        )
        .await
        .expect("seed counts")
        .expect("remote account");

        // The profile itself still answers, from what it already learned: a profile with
        // an old count is a profile, and the peer being down does not fail that read.
        let (status, body) = send_anon(&app, "GET", &format!("/api/v1/accounts/{id}")).await;
        assert_eq!(status.as_u16(), 200, "account read: {body}");
        assert_eq!(json_of(&body)["statuses_count"], 42);

        // With no stored post, the first statuses read fetches only what the page needs:
        // the outbox walk fails inline and the empty page reports what could not be loaded
        // instead of passing for an account that posted nothing.
        let (status, body) =
            send_anon(&app, "GET", &format!("/api/v1/accounts/{id}/statuses")).await;
        assert_eq!(status.as_u16(), 502, "statuses page: {body}");
        assert!(
            body.contains("42"),
            "the message names what could not be loaded: {body}"
        );
        let stored = store
            .account(&id)
            .await
            .expect("read account")
            .expect("row");
        assert!(
            stored.remote_outbox_failed,
            "the failed on-demand walk is recorded"
        );
    })
    .await;
}

#[tokio::test]
async fn a_profile_load_fetches_only_its_page_and_the_cursor_continues_later() {
    allow_peer();
    let first = "https://origin.test/notes/1";
    let older = "https://origin.test/notes/2";
    let (base, page_two_reads) = start_outbox_peer(
        vec![announce(first, "2026-01-02T00:00:00Z")],
        vec![announce(older, "2026-01-01T00:00:00Z")],
    )
    .await;
    run_db_test(move |store, app| async move {
        let pool = store.pool();
        let id = seed_remote(pool, &format!("{base}/users/alice"), PEER, "alice").await;
        seed_original(pool, first).await;
        seed_original(pool, older).await;

        let (status, headers, body) = send_with_headers(
            &app,
            "GET",
            &format!("/api/v1/accounts/{id}/statuses?limit=1"),
            None,
        )
        .await;
        assert_eq!(status.as_u16(), 200, "statuses page: {body}");
        let page = json_of(&body);
        assert_eq!(
            page.as_array().map(Vec::len),
            Some(1),
            "the first page fetches only the row it needs: {body}"
        );
        assert_eq!(
            page[0]["uri"], "https://origin.test/notes/1/activity",
            "the wrapper records the Announce activity id: {page}"
        );
        assert_eq!(
            page[0]["url"], "https://origin.test/notes/1/activity",
            "the wrapper URL is its canonical Announce identity: {page}"
        );
        assert_eq!(
            page[0]["reblog"]["url"], first,
            "the wrapped note keeps its own URL: {page}"
        );
        assert_eq!(
            header_value(&headers, "x-nodus-backfill"),
            Some("complete"),
            "remaining history is on demand, not auto-background work"
        );
        assert_eq!(
            page_two_reads.load(Ordering::SeqCst),
            0,
            "a first page of one row must not continue to the next outbox page"
        );
        wait_for_account(&store, &id, "the bounded walk to leave page two", |row| {
            row.remote_outbox_next
                .as_deref()
                .is_some_and(|next| next.ends_with("/outbox/page2"))
                && !row.remote_outbox_failed
        })
        .await;
        let next_url = link_target(&headers).expect("a Link cursor for the older page");
        assert!(
            next_url.contains(&format!("/api/v1/accounts/{id}/statuses?max_id=")),
            "the Link points at the account statuses page: {next_url}"
        );

        // Following the cursor is the explicit trigger that walks the next outbox page.
        let (status, headers, body) = send_with_headers(&app, "GET", &next_url, None).await;
        assert_eq!(status.as_u16(), 200, "older page: {body}");
        assert_eq!(
            page_two_reads.load(Ordering::SeqCst),
            1,
            "following the cursor walks the saved next page once"
        );
        let older_page = json_of(&body);
        assert_eq!(older_page.as_array().map(Vec::len), Some(1), "{body}");
        assert_eq!(
            older_page[0]["reblog"]["url"], older,
            "following the Link returns the next stored page: {older_page}"
        );
        assert!(
            link_target(&headers).is_none(),
            "the outbox ended, so no artificial cursor loops back to the same page"
        );
        wait_for_stored_statuses(pool, &id, 2).await;
    })
    .await;
}

#[tokio::test]
async fn a_cursor_page_walks_the_next_outbox_page_without_the_first_load_draining_it() {
    allow_peer();
    let first = "https://origin.test/notes/1";
    let older = "https://origin.test/notes/2";
    let (base, page_two_reads, release_page_two) = start_gated_outbox_peer(
        vec![announce(first, "2026-01-02T00:00:00Z")],
        vec![announce(older, "2026-01-01T00:00:00Z")],
    )
    .await;
    run_db_test(move |store, app| async move {
        let pool = store.pool();
        let id = seed_remote(pool, &format!("{base}/users/alice"), PEER, "alice").await;
        seed_original(pool, first).await;
        seed_original(pool, older).await;

        let (status, headers, body) = send_with_headers(
            &app,
            "GET",
            &format!("/api/v1/accounts/{id}/statuses?limit=1"),
            None,
        )
        .await;
        assert_eq!(status.as_u16(), 200, "statuses page: {body}");
        let first = json_of(&body);
        assert_eq!(
            first.as_array().map(Vec::len),
            Some(1),
            "the first page fetches only its own row: {body}"
        );
        assert_eq!(
            header_value(&headers, "x-nodus-backfill"),
            Some("complete"),
            "remaining history is on demand, not automatic pending work"
        );
        let stored = store
            .account(&id)
            .await
            .expect("read account")
            .expect("row");
        assert!(
            stored
                .remote_outbox_next
                .as_deref()
                .is_some_and(|next| next.ends_with("/outbox/page2")),
            "the walk leaves page two on the durable cursor"
        );
        assert_eq!(
            page_two_reads.load(Ordering::SeqCst),
            0,
            "the first load does not request the gated next page on its own"
        );

        let (status, headers, body) = send_with_headers(
            &app,
            "GET",
            &format!("/api/v1/accounts/{id}/statuses?limit=1"),
            None,
        )
        .await;
        assert_eq!(status.as_u16(), 200, "first stored page: {body}");
        assert_eq!(
            header_value(&headers, "x-nodus-backfill"),
            Some("complete"),
            "a saved cursor is on demand, not automatic pending work"
        );
        let first_page = json_of(&body);
        assert_eq!(first_page.as_array().map(Vec::len), Some(1), "{body}");
        let cursor = first_page[0]["id"]
            .as_str()
            .expect("first status id")
            .to_owned();
        let next_url = link_target(&headers).expect("a Link cursor for the saved next page");
        assert!(
            next_url.contains(&format!("max_id={cursor}")),
            "the Link stays on the stored cursor: {next_url}"
        );

        release_page_two.notify_one();
        let (status, headers, body) = send_with_headers(&app, "GET", &next_url, None).await;
        assert_eq!(status.as_u16(), 200, "older page after fill: {body}");
        assert_eq!(
            page_two_reads.load(Ordering::SeqCst),
            1,
            "the explicit older-page request fetches the saved next page once"
        );
        let older_page = json_of(&body);
        assert_eq!(older_page.as_array().map(Vec::len), Some(1), "{body}");
        assert_eq!(
            older_page[0]["reblog"]["url"], older,
            "the older page is now served from storage: {older_page}"
        );
        assert!(
            link_target(&headers).is_none(),
            "the outbox ended, so the page has no further cursor"
        );
    })
    .await;
}

#[tokio::test]
async fn an_outbox_page_that_stores_nothing_falls_back_once_to_the_next_page() {
    allow_peer();
    let first = "https://origin.test/notes/1";
    let bob = "https://origin.test/users/bob";
    let (base, page_two_reads) = start_outbox_peer(
        vec![json!({ "type": "Like", "object": first })],
        vec![announce_embedded(first, bob, "2026-01-02T00:00:00Z")],
    )
    .await;
    run_db_test(move |store, app| async move {
        let pool = store.pool();
        let id = seed_remote(pool, &format!("{base}/users/alice"), PEER, "alice").await;
        seed_remote(pool, bob, "origin.test", "bob").await;

        let (status, headers, body) = send_with_headers(
            &app,
            "GET",
            &format!("/api/v1/accounts/{id}/statuses"),
            None,
        )
        .await;
        assert_eq!(status.as_u16(), 200, "statuses page: {body}");
        assert_eq!(header_value(&headers, "x-nodus-backfill"), Some("complete"));
        let page = json_of(&body);
        assert_eq!(
            page.as_array().map(Vec::len),
            Some(1),
            "the fallback page's status comes back with the first page: {body}"
        );
        assert_eq!(
            page[0]["url"], "https://origin.test/notes/1/activity",
            "the embedded Announce stores its activity URL: {page}"
        );
        assert_eq!(
            page_two_reads.load(Ordering::SeqCst),
            1,
            "a first page that stored nothing walks one fallback page"
        );
        let stored = store
            .account(&id)
            .await
            .expect("read account")
            .expect("row");
        assert!(stored.remote_outbox_next.is_none() && !stored.remote_outbox_failed);

        let (status, headers, body) = send_with_headers(
            &app,
            "GET",
            &format!("/api/v1/accounts/{id}/statuses"),
            None,
        )
        .await;
        assert_eq!(status.as_u16(), 200, "fallback statuses page: {body}");
        assert_eq!(header_value(&headers, "x-nodus-backfill"), Some("complete"));
        assert_eq!(json_of(&body).as_array().map(Vec::len), Some(1), "{body}");
    })
    .await;
}

#[tokio::test]
async fn a_full_outbound_budget_serves_stored_profile_and_empty_posts_without_peer_failure() {
    allow_peer();
    let budget = RemoteBudgetConfig {
        concurrency: 1,
        acquire_timeout: Duration::from_millis(20),
        ..RemoteBudgetConfig::default()
    };
    run_db_test_with_budget(budget, |store, state, app| async move {
        let pool = store.pool();
        let id = seed_remote(
            pool,
            "https://unreachable.invalid/users/carol",
            "unreachable.invalid",
            "carol",
        )
        .await;
        accounts::save_remote_backfill(
            pool,
            &id,
            &RemoteBackfill {
                followers_count: Some(7),
                following_count: Some(8),
                statuses_count: Some(42),
                display_name: Some("Stored Carol"),
                ..RemoteBackfill::default()
            },
        )
        .await
        .expect("seed stored profile")
        .expect("remote account");
        // Keep the stored columns while making the profile due again, so the request
        // below really reaches the denied fetch path.
        sqlx::query("UPDATE account SET remote_backfill_at = NULL WHERE id = $1")
            .bind(&id)
            .execute(pool)
            .await
            .expect("make profile due");
        let held = state
            .remote_budget()
            .acquire("unreachable.invalid")
            .await
            .expect("hold the only outbound slot");

        let (status, body) = send_anon(&app, "GET", &format!("/api/v1/accounts/{id}")).await;
        assert_eq!(status.as_u16(), 200, "account read: {body}");
        let account = json_of(&body);
        assert_eq!(account["display_name"], "Stored Carol");
        assert_eq!(account["followers_count"], 7);
        assert_eq!(account["statuses_count"], 42);
        let stored = store
            .account(&id)
            .await
            .expect("read account")
            .expect("row");
        assert!(
            !stored.remote_backfill_failed,
            "a budget refusal must not mark the peer failed"
        );

        let (status, headers, body) = send_with_headers(
            &app,
            "GET",
            &format!("/api/v1/accounts/{id}/statuses"),
            None,
        )
        .await;
        assert_eq!(status.as_u16(), 200, "statuses page: {body}");
        assert_eq!(json_of(&body), json!([]));
        assert_eq!(
            header_value(&headers, "x-nodus-backfill"),
            Some("complete"),
            "a denied on-demand walk does not leave automatic pending work"
        );
        let stored = store
            .account(&id)
            .await
            .expect("read account")
            .expect("row");
        assert!(
            stored.remote_outbox_at.is_some(),
            "the denied on-demand walk records its attempt"
        );
        assert!(
            !stored.remote_outbox_failed,
            "a budget refusal must not mark the outbox failed"
        );
        assert_eq!(stored.remote_outbox_next, None);

        let (status, headers, body) =
            send_with_headers(&app, "GET", &format!("/api/v1/pages/profile/{id}"), None).await;
        assert_eq!(status.as_u16(), 200, "profile page: {body}");
        assert_eq!(header_value(&headers, "x-nodus-backfill"), None);
        let page = json_of(&body);
        assert_eq!(page["account"]["display_name"], "Stored Carol");
        assert_eq!(page["statuses"], json!([]));
        assert_eq!(page["backfill_pending"], false);
        drop(held);
    })
    .await;
}

#[tokio::test]
async fn a_profile_page_reports_pending_for_one_bounded_outbox_step_then_paginates() {
    allow_peer();
    let first = "https://origin.test/notes/1";
    let older = "https://origin.test/notes/2";
    let (base, page_two_reads, release_page_two) = start_gated_outbox_peer(
        vec![announce(first, "2026-01-02T00:00:00Z")],
        vec![announce(older, "2026-01-01T00:00:00Z")],
    )
    .await;
    run_db_test(move |store, app| async move {
        let pool = store.pool();
        let id = seed_remote(pool, &format!("{base}/users/alice"), PEER, "alice").await;
        seed_original(pool, first).await;
        seed_original(pool, older).await;

        let (status, _, body) = send_with_headers(
            &app,
            "GET",
            &format!("/api/v1/pages/profile/{id}?limit=1"),
            None,
        )
        .await;
        assert_eq!(status.as_u16(), 200, "profile page: {body}");
        let page = json_of(&body);
        assert_eq!(
            page["statuses"].as_array().map(Vec::len),
            Some(1),
            "the first page fetches only its own row: {page}"
        );
        assert_eq!(page["statuses"][0]["reblog"]["url"], first, "{page}");
        assert_eq!(
            page["backfill_pending"], false,
            "remaining history does not make clients auto-poll: {page}"
        );
        assert_eq!(
            page["account"]["statuses_count"], 1_006,
            "profile metadata was still read inline on the first load"
        );
        assert_eq!(
            page_two_reads.load(Ordering::SeqCst),
            0,
            "the first page of one row does not touch the gated next page"
        );
        let stored = store
            .account(&id)
            .await
            .expect("read account")
            .expect("row");
        assert!(
            stored
                .remote_outbox_next
                .as_deref()
                .is_some_and(|next| next.ends_with("/outbox/page2")),
            "the walk leaves page two on the durable cursor"
        );
        release_page_two.notify_one();

        let (status, _, body) = send_with_headers(
            &app,
            "GET",
            &format!("/api/v1/pages/profile/{id}?limit=1"),
            None,
        )
        .await;
        assert_eq!(status.as_u16(), 200, "profile page first page: {body}");
        let page = json_of(&body);
        assert_eq!(page["backfill_pending"], false, "{page}");
        assert_eq!(page["statuses"].as_array().map(Vec::len), Some(1), "{page}");
        assert_eq!(page["statuses"][0]["reblog"]["url"], first, "{page}");
        let cursor = page["page"]["next"]
            .as_str()
            .expect("a next cursor for the older post")
            .to_owned();

        let (status, _, body) = send_with_headers(
            &app,
            "GET",
            &format!("/api/v1/pages/profile/{id}?limit=1&max_id={cursor}"),
            None,
        )
        .await;
        assert_eq!(status.as_u16(), 200, "profile older page: {body}");
        assert_eq!(page_two_reads.load(Ordering::SeqCst), 1);
        let older_page = json_of(&body);
        assert_eq!(older_page["backfill_pending"], false, "{older_page}");
        assert_eq!(
            older_page["statuses"].as_array().map(Vec::len),
            Some(1),
            "{older_page}"
        );
        assert_eq!(
            older_page["statuses"][0]["reblog"]["url"], older,
            "{older_page}"
        );
        assert!(older_page["page"]["next"].is_null(), "{older_page}");
    })
    .await;
}

#[tokio::test]
async fn an_on_demand_outbox_fill_does_not_stream_per_row_live_updates() {
    allow_peer();
    let first = "https://origin.test/notes/1";
    let (base, _page_two_reads) =
        start_outbox_peer(vec![announce(first, "2026-01-02T00:00:00Z")], Vec::new()).await;
    run_db_test(move |store, app| async move {
        let pool = store.pool();
        let id = seed_remote(pool, &format!("{base}/users/alice"), PEER, "alice").await;
        seed_original(pool, first).await;
        let viewer = create_account(pool, "streamviewer").await;
        let token = create_token(pool, &viewer, &["read"]).await;

        let request = Request::builder()
            .uri(format!(
                "/api/v1/streaming?stream=user&access_token={token}"
            ))
            .body(Body::empty())
            .expect("stream request");
        let response = app.clone().oneshot(request).await.expect("stream response");
        assert_eq!(response.status(), StatusCode::OK);
        let mut body = response.into_body();
        let opening = next_chunk(&mut body, Duration::from_secs(2), "opening comment").await;
        assert!(opening.starts_with(':'), "got {opening:?}");

        // The viewer opens the profile; the first page fills on demand synchronously.
        let (status, _, response_body) = send_with_headers(
            &app,
            "GET",
            &format!("/api/v1/accounts/{id}/statuses"),
            Some(&token),
        )
        .await;
        assert_eq!(status.as_u16(), 200, "statuses read: {response_body}");
        assert_eq!(
            json_of(&response_body).as_array().map(Vec::len),
            Some(1),
            "{response_body}"
        );
        let stored = store
            .account(&id)
            .await
            .expect("read account")
            .expect("row");
        assert!(
            stored.remote_outbox_at.is_some() && !stored.remote_outbox_failed,
            "the on-demand fill recorded its walk"
        );

        // Historical backfill rows must not be streamed as per-row update events into the
        // viewer's profile timeline; a refetch sees them through ordinary pagination.
        let stray = tokio::time::timeout(Duration::from_millis(750), body.frame()).await;
        assert!(
            stray.is_err(),
            "historical backfill rows must not publish per-row live update events"
        );
    })
    .await;
}

async fn seed_cursor_note(
    pool: &PgPool,
    account_id: &str,
    note_id: &str,
    created_at: &str,
) -> String {
    let uri = format!("https://{NOTES_PEER}/notes/{note_id}");
    let id = nodus_server_core::Id::new().to_string();
    statuses::upsert_remote(
        pool,
        &NewRemoteStatus {
            id: &id,
            account_id,
            uri: &uri,
            content: "cursor note",
            content_html: "<p>cursor note</p>",
            spoiler_text: "",
            sensitive: false,
            visibility: "public",
            in_reply_to_id: None,
            in_reply_to_account_id: None,
            created_at: chrono::DateTime::parse_from_rfc3339(created_at)
                .expect("cursor time")
                .with_timezone(&Utc),
            language: None,
        },
    )
    .await
    .expect("store cursor note");
    id
}

#[tokio::test]
#[allow(clippy::too_many_lines)]
async fn misskey_cursor_older_page_fetches_strictly_older_notes_and_sorts_canonically() {
    allow_peer();
    let (base, requests) = start_notes_peer().await;
    run_db_test(move |store, app| async move {
        let pool = store.pool();
        let id = seed_remote(pool, &format!("{base}/users/alice"), NOTES_PEER, "alice").await;
        accounts::save_remote_backfill(pool, &id, &RemoteBackfill::default())
            .await
            .expect("stamp profile metadata")
            .expect("remote account");
        let saved_cursor = format!("{base}/users/alice/outbox?page=9");
        accounts::save_remote_outbox(pool, &id, Some(&saved_cursor), false)
            .await
            .expect("save historical outbox cursor");

        let cursor_id = seed_cursor_note(pool, &id, "cursor", "2026-05-01T00:00:00Z").await;
        let (status, headers, body) = send_with_headers(
            &app,
            "GET",
            &format!("/api/v1/accounts/{id}/statuses?limit=2&max_id={cursor_id}"),
            None,
        )
        .await;
        assert_eq!(status.as_u16(), 200, "cursor page: {body}");
        let page = json_of(&body);
        let older_one = statuses::by_uri(pool, &format!("{base}/notes/older1"))
            .await
            .expect("look up older one")
            .expect("older one stored");
        let older_two = statuses::by_uri(pool, &format!("{base}/notes/older2"))
            .await
            .expect("look up older two")
            .expect("older two stored");
        let ids: Vec<&str> = page
            .as_array()
            .expect("array")
            .iter()
            .map(|item| item["id"].as_str().expect("id"))
            .collect();
        assert_eq!(
            ids,
            vec![older_one.id.as_str(), older_two.id.as_str()],
            "stored notes are returned in canonical (created_at, id) order: {body}"
        );
        assert_eq!(
            header_value(&headers, "x-nodus-backfill"),
            Some("complete"),
            "a filled older page is complete"
        );
        let next = link_target(&headers).expect("link to the next older page");
        assert!(
            next.contains(&format!("max_id={}", older_two.id)),
            "the next cursor is the oldest returned row: {next}"
        );
        let requested = requests
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone();
        assert_eq!(
            requested,
            vec!["cursor".to_owned()],
            "the Misskey API was asked with untilId equal to the cursor note id"
        );
        let account = store
            .account(&id)
            .await
            .expect("read account")
            .expect("account row");
        assert_eq!(
            account.remote_outbox_next.as_deref(),
            Some(saved_cursor.as_str()),
            "the saved full-history cursor is untouched by cursor-based paging"
        );

        // Asking past the oldest returned note: the origin returns no older notes, so the
        // page ends cleanly with no looping Link cursor.
        let (status, headers, body) = send_with_headers(
            &app,
            "GET",
            &format!(
                "/api/v1/accounts/{id}/statuses?limit=2&max_id={}",
                older_two.id
            ),
            None,
        )
        .await;
        assert_eq!(status.as_u16(), 200, "exhausted older page: {body}");
        assert_eq!(json_of(&body), json!([]));
        assert!(
            link_target(&headers).is_none(),
            "genuine exhaustion must not loop the same cursor: {:?}",
            header_value(&headers, "link")
        );
        assert_eq!(
            header_value(&headers, "x-nodus-backfill"),
            Some("complete"),
            "genuine exhaustion is complete"
        );

        // A failed cursor fetch stays pending and keeps a resumable cursor.
        let broken_id = seed_cursor_note(pool, &id, "broken", "2026-03-01T00:00:00Z").await;
        let (status, headers, body) = send_with_headers(
            &app,
            "GET",
            &format!("/api/v1/accounts/{id}/statuses?limit=2&max_id={broken_id}"),
            None,
        )
        .await;
        assert_eq!(status.as_u16(), 200, "failed cursor page: {body}");
        assert_eq!(json_of(&body), json!([]));
        assert_eq!(
            header_value(&headers, "x-nodus-backfill"),
            Some("pending"),
            "a failed older-page fetch must not report complete"
        );
        let next = link_target(&headers).expect("resumable cursor on failure");
        assert!(
            next.contains(&format!("max_id={broken_id}")),
            "the failed page keeps the same cursor for retry: {next}"
        );
        let account = store
            .account(&id)
            .await
            .expect("read account")
            .expect("account row");
        assert_eq!(
            account.remote_outbox_next.as_deref(),
            Some(saved_cursor.as_str())
        );
    })
    .await;
}
