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

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Once};

use axum::extract::State;
use axum::routing::get;
use axum::{Json, Router};
use serde_json::{json, Value};
use sqlx::PgPool;
use tokio::net::TcpListener;

use nodus_server_store::accounts::{self, RemoteAccount, RemoteBackfill};
use support::{json_of, run_db_test, send_anon};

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
        "name": "Alice",
        "summary": "<p>Hello from the peer</p>",
        "inbox": format!("{}/users/alice/inbox", peer.base),
        "followers": format!("{}/users/alice/followers", peer.base),
        "following": format!("{}/users/alice/following", peer.base),
        "outbox": format!("{}/users/alice/outbox", peer.base),
        "attachment": [
            { "type": "PropertyValue", "name": "FANBOX", "value": "https://example.test/fanbox" }
        ],
        "publicKey": { "publicKeyPem": "-----BEGIN PUBLIC KEY-----\n" }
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
        assert!(
            account["note"]
                .as_str()
                .is_some_and(|note| note.contains("Hello from the peer")),
            "bio: {}",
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
