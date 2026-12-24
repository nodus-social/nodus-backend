//! The profile read of a remote account this instance has never fetched.
//!
//! A remote account row only holds what arrived with an activity: a note, an actor
//! document, no counts and no outbox. These tests drive a real listener on a named loopback
//! peer — the same escape hatch `insecure_peers` uses — so the assertions are about the
//! documents a profile load actually reads and the row it leaves behind, not about a mock.
//!
//! The outbox *ingest* cannot be driven this way: `activitypub::validate_remote_url` refuses
//! the only loopback alias this harness has (`localhost.localdomain` ends in `.localdomain`),
//! so a note served from here is refused by the inbound gate before it is stored. What a
//! stored outbox page becomes is covered by the store's `remote_backfill` tests and the
//! existing `ingest_note` contract tests.

mod support;

#[path = "remote_backfill/outbox_peer.rs"]
mod outbox_peer;

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Once};
use std::time::Duration;

use axum::extract::State;
use axum::routing::{get, post};
use axum::{Json, Router};
use chrono::Utc;
use serde_json::{json, Value};
use sqlx::PgPool;
use tokio::net::TcpListener;

use nodus_server_api::remote_budget::RemoteBudgetConfig;
use nodus_server_store::accounts::{self, RemoteAccount, RemoteBackfill};
use nodus_server_store::statuses::{self, NewRemoteStatus};
use outbox_peer::{announce, announce_embedded, start_outbox_peer};
use support::{create_account, json_of, run_db_test, run_db_test_with_budget, send_anon};

/// The peer name the tests allow: a dot, a name, and an `/etc/hosts` alias for loopback.
const PEER: &str = "localhost.localdomain";

/// Names the peer for the outbound guard, once per test binary and before any request.
///
/// Both variables are read into a process-wide cache the first time the outbound client is
/// built, so every test here calls this first — a test that ran earlier without it would
/// freeze an empty allowlist for the whole binary.
fn allow_peer() {
    static ALLOW: Once = Once::new();
    ALLOW.call_once(|| {
        std::env::set_var("NODUS_ALLOW_INSECURE_PEERS", PEER);
        std::env::set_var("NODUS_ALLOW_PRIVATE_HOSTS", PEER);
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

async fn misskey_show_user() -> Json<Value> {
    Json(json!({
        "username": "misskey",
        "host": null,
        "description": "Coffee & <tea>",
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
        },
    )
    .await
    .expect("store the boosted note");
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
        assert_eq!(account["display_name"], "Alice :nsfw:");
        assert_eq!(account["emojis"][0]["shortcode"], "nsfw");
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
    })
    .await;
}

#[tokio::test]
async fn a_local_account_has_no_roles() {
    run_db_test(|store, app| async move {
        let id = create_account(store.pool(), "noroles").await;
        let (status, body) = send_anon(&app, "GET", &format!("/api/v1/accounts/{id}")).await;
        assert_eq!(status.as_u16(), 200, "account read: {body}");
        assert_eq!(json_of(&body)["roles"], json!([]));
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

        // The posts are a different matter: an empty page would read as "this account
        // posted nothing" while the account itself says it has 42.
        let (status, body) =
            send_anon(&app, "GET", &format!("/api/v1/accounts/{id}/statuses")).await;
        assert_eq!(status.as_u16(), 502, "statuses page: {body}");
        assert!(
            body.contains("42"),
            "the message names what could not be loaded: {body}"
        );
    })
    .await;
}

#[tokio::test]
async fn a_first_profile_load_walks_one_outbox_page_and_leaves_the_next_cursor() {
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

        let (status, body) =
            send_anon(&app, "GET", &format!("/api/v1/accounts/{id}/statuses")).await;
        assert_eq!(status.as_u16(), 200, "statuses page: {body}");
        let page = json_of(&body);
        assert_eq!(
            page.as_array().map(Vec::len),
            Some(1),
            "the first outbox page's status: {body}"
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
            page_two_reads.load(Ordering::SeqCst),
            0,
            "one page that stored statuses ends the request"
        );
        let stored = store
            .account(&id)
            .await
            .expect("read account")
            .expect("row");
        assert_eq!(
            stored.remote_outbox_next,
            Some(format!("{base}/users/alice/outbox/page2"))
        );
    })
    .await;
}

#[tokio::test]
async fn load_older_with_a_cursor_walks_the_next_outbox_page() {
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

        let (status, body) =
            send_anon(&app, "GET", &format!("/api/v1/accounts/{id}/statuses")).await;
        assert_eq!(status.as_u16(), 200, "statuses page: {body}");
        let first_page = json_of(&body);
        let cursor = first_page[0]["id"]
            .as_str()
            .expect("first status id")
            .to_owned();

        let (status, body) = send_anon(
            &app,
            "GET",
            &format!("/api/v1/accounts/{id}/statuses?max_id={cursor}"),
        )
        .await;
        assert_eq!(status.as_u16(), 200, "older page: {body}");
        assert_eq!(
            json_of(&body).as_array().map(Vec::len),
            Some(1),
            "the next outbox page's status: {body}"
        );
        assert_eq!(
            page_two_reads.load(Ordering::SeqCst),
            1,
            "load older walks one next outbox page"
        );
        let stored = store
            .account(&id)
            .await
            .expect("read account")
            .expect("row");
        assert_eq!(stored.remote_outbox_next, None, "the outbox ended");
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

        let (status, body) =
            send_anon(&app, "GET", &format!("/api/v1/accounts/{id}/statuses")).await;
        assert_eq!(status.as_u16(), 200, "fallback statuses page: {body}");
        let page = json_of(&body);
        assert_eq!(
            page.as_array().map(Vec::len),
            Some(1),
            "the fallback page's status: {body}"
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
        assert_eq!(
            store
                .account(&id)
                .await
                .expect("read account")
                .expect("row")
                .remote_outbox_next,
            None,
            "the embedded boost was stored without fetching its target"
        );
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

        let (status, body) =
            send_anon(&app, "GET", &format!("/api/v1/accounts/{id}/statuses")).await;
        assert_eq!(status.as_u16(), 200, "statuses page: {body}");
        assert_eq!(json_of(&body), json!([]));
        let stored = store
            .account(&id)
            .await
            .expect("read account")
            .expect("row");
        assert!(
            !stored.remote_outbox_failed,
            "a budget refusal must not mark the outbox failed"
        );
        assert_eq!(stored.remote_outbox_next, None);

        let (status, body) = send_anon(&app, "GET", &format!("/api/v1/pages/profile/{id}")).await;
        assert_eq!(status.as_u16(), 200, "profile page: {body}");
        let page = json_of(&body);
        assert_eq!(page["account"]["display_name"], "Stored Carol");
        assert_eq!(page["statuses"], json!([]));
        drop(held);
    })
    .await;
}
