//! A peer whose outbox has a second page, so the lazy walk's page reads can be counted.
//!
//! The collection carries page one inline under `first` and links `/page2` as `next`;
//! every read of that next page is counted, which is what proves a request stopped after
//! one page or took its single zero-stored fallback.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use axum::extract::State;
use axum::routing::get;
use axum::{Json, Router};
use serde_json::{json, Value};
use tokio::net::TcpListener;
use tokio::sync::Notify;

use super::PEER;

#[derive(Clone)]
struct OutboxPeer {
    base: String,
    page_one: Arc<Vec<Value>>,
    page_two: Arc<Vec<Value>>,
    page_two_reads: Arc<AtomicUsize>,
    /// When present, `page2` announces it was reached and waits for one release.
    page_two_gate: Option<Arc<Notify>>,
}

pub(super) async fn start_outbox_peer(
    page_one: Vec<Value>,
    page_two: Vec<Value>,
) -> (String, Arc<AtomicUsize>) {
    let (base, page_two_reads, _gate) = start_outbox_peer_with_gate(page_one, page_two, None).await;
    (base, page_two_reads)
}

/// A peer whose page-two read blocks until the returned gate is notified, so a test can
/// observe the stored page one and `pending` state before the background walk continues.
pub(super) async fn start_gated_outbox_peer(
    page_one: Vec<Value>,
    page_two: Vec<Value>,
) -> (String, Arc<AtomicUsize>, Arc<Notify>) {
    let gate = Arc::new(Notify::new());
    let (base, page_two_reads, _) =
        start_outbox_peer_with_gate(page_one, page_two, Some(Arc::clone(&gate))).await;
    (base, page_two_reads, gate)
}

async fn start_outbox_peer_with_gate(
    page_one: Vec<Value>,
    page_two: Vec<Value>,
    page_two_gate: Option<Arc<Notify>>,
) -> (String, Arc<AtomicUsize>, Option<Arc<Notify>>) {
    let listener = TcpListener::bind((PEER, 0))
        .await
        .expect("bind the outbox peer listener");
    let port = listener.local_addr().expect("peer address").port();
    let base = format!("http://{PEER}:{port}");
    let page_two_reads = Arc::new(AtomicUsize::new(0));
    let peer = OutboxPeer {
        base: base.clone(),
        page_one: Arc::new(page_one),
        page_two: Arc::new(page_two),
        page_two_reads: Arc::clone(&page_two_reads),
        page_two_gate: page_two_gate.clone(),
    };
    let app = Router::new()
        .route("/users/alice", get(outbox_actor))
        .route("/users/alice/followers", get(outbox_followers))
        .route("/users/alice/following", get(outbox_following))
        .route("/users/alice/outbox", get(outbox_root))
        .route("/users/alice/outbox/page2", get(outbox_page_two))
        .with_state(peer);
    tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    (base, page_two_reads, page_two_gate)
}

async fn outbox_actor(State(peer): State<OutboxPeer>) -> Json<Value> {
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
        "publicKey": { "publicKeyPem": "-----BEGIN PUBLIC KEY-----\n" }
    }))
}

async fn outbox_followers(State(peer): State<OutboxPeer>) -> Json<Value> {
    Json(json!({
        "id": format!("{}/users/alice/followers", peer.base),
        "type": "OrderedCollection",
        "totalItems": 12
    }))
}

async fn outbox_following(State(peer): State<OutboxPeer>) -> Json<Value> {
    Json(json!({
        "id": format!("{}/users/alice/following", peer.base),
        "type": "OrderedCollection",
        "totalItems": 34
    }))
}

async fn outbox_root(State(peer): State<OutboxPeer>) -> Json<Value> {
    Json(json!({
        "id": format!("{}/users/alice/outbox", peer.base),
        "type": "OrderedCollection",
        "totalItems": 1_006,
        "first": {
            "id": format!("{}/users/alice/outbox", peer.base),
            "type": "OrderedCollectionPage",
            "orderedItems": peer.page_one.as_ref().clone(),
            "next": format!("{}/users/alice/outbox/page2", peer.base)
        }
    }))
}

async fn outbox_page_two(State(peer): State<OutboxPeer>) -> Json<Value> {
    peer.page_two_reads.fetch_add(1, Ordering::SeqCst);
    if let Some(gate) = &peer.page_two_gate {
        gate.notified().await;
    }
    Json(json!({
        "id": format!("{}/users/alice/outbox/page2", peer.base),
        "type": "OrderedCollectionPage",
        "orderedItems": peer.page_two.as_ref().clone()
    }))
}

/// An `Announce` naming a note by URL, the shape both Mastodon and Misskey publish.
pub(super) fn announce(uri: &str, published: &str) -> Value {
    json!({
        "type": "Announce",
        "id": format!("{uri}/activity"),
        "published": published,
        "object": uri
    })
}

/// An `Announce` embedding the announced note, which must cost no target fetch.
pub(super) fn announce_embedded(note: &str, author: &str, published: &str) -> Value {
    json!({
        "type": "Announce",
        "id": format!("{note}/activity"),
        "published": published,
        "object": {
            "id": note,
            "type": "Note",
            "attributedTo": author,
            "published": published,
            "content": "<p>boosted</p>",
            "to": ["https://www.w3.org/ns/activitystreams#Public"]
        }
    })
}
