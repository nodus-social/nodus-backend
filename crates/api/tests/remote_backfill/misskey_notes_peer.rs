//! A loopback Misskey-ish peer answering `POST /api/users/notes` for cursor older-page
//! tests, recording every `untilId` it was asked for.

use std::sync::{Arc, Mutex};

use axum::extract::State;
use axum::http::StatusCode;
use axum::routing::{get, post};
use axum::{Json, Router};
use serde_json::{json, Value};
use tokio::net::TcpListener;

use super::NOTES_PEER;

#[derive(Clone)]
struct NotesPeer {
    base: String,
    requests: Arc<Mutex<Vec<String>>>,
}

pub(super) async fn start_notes_peer() -> (String, Arc<Mutex<Vec<String>>>) {
    let listener = TcpListener::bind((NOTES_PEER, 0))
        .await
        .expect("bind notes peer listener");
    let port = listener.local_addr().expect("peer address").port();
    let base = format!("http://{NOTES_PEER}:{port}");
    let requests = Arc::new(Mutex::new(Vec::new()));
    let app = Router::new()
        .route("/users/alice", get(actor))
        .route("/api/users/notes", post(user_notes))
        .with_state(NotesPeer {
            base: base.clone(),
            requests: Arc::clone(&requests),
        });
    tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    (base, requests)
}

async fn actor(State(peer): State<NotesPeer>) -> Json<Value> {
    Json(json!({
        "id": format!("{}/users/alice", peer.base),
        "type": "Person",
        "preferredUsername": "alice",
        "name": "Alice",
        "summary": "<p>Hello</p>",
        "inbox": format!("{}/users/alice/inbox", peer.base),
        "followers": format!("{}/users/alice/followers", peer.base),
        "following": format!("{}/users/alice/following", peer.base),
        "outbox": format!("{}/users/alice/outbox", peer.base),
        "_misskey_theme": "dark",
        "publicKey": { "publicKeyPem": "-----BEGIN PUBLIC KEY-----\n" }
    }))
}

fn note(id: &str, created_at: &str, text: &str) -> Value {
    json!({
        "id": id,
        "createdAt": created_at,
        "content": format!("<p>{text}</p>"),
        "visibility": "public",
        "user": { "id": "alice", "username": "alice", "host": null }
    })
}

async fn user_notes(
    State(peer): State<NotesPeer>,
    Json(body): Json<Value>,
) -> (StatusCode, Json<Value>) {
    let until_id = body
        .get("untilId")
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_owned();
    peer.requests
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .push(until_id.clone());
    match until_id.as_str() {
        "cursor" => (
            StatusCode::OK,
            Json(json!([
                note("older2", "2026-04-01T00:00:00Z", "older two"),
                note("older1", "2026-04-02T00:00:00Z", "older one"),
            ])),
        ),
        "broken" => (StatusCode::INTERNAL_SERVER_ERROR, Json(json!({}))),
        _ => (StatusCode::OK, Json(json!([]))),
    }
}
