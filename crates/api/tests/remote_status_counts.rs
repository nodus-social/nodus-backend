//! Reading remote status counts from their origin on status and thread reads.
//!
//! A real loopback peer stands in for Misskey and an `ActivityPub` server, so the
//! assertions cover the request each path actually makes, the counts the DTO exposes, the
//! TTL cache, and that a profile list serves stored counts without asking per post.

mod support;

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Once};
use std::time::Duration;

use axum::extract::{Path, State};
use axum::http::StatusCode;
use axum::routing::{get, post};
use axum::{Json, Router};
use chrono::Utc;
use serde_json::{json, Value};
use sqlx::PgPool;
use tokio::net::TcpListener;

use nodus_server_api::remote_budget::RemoteBudgetConfig;
use nodus_server_store::accounts::{self, RemoteAccount, RemoteBackfill};
use nodus_server_store::remote_counts::{self, RemoteStatusCounts};
use nodus_server_store::remote_thread_backfill;
use nodus_server_store::statuses::{self, NewRemoteStatus};
use support::{
    create_account, create_status, create_token, json_of, run_db_test, run_db_test_with_budget,
    send, send_anon,
};

/// The peer name the tests allow: the same `/etc/hosts` loopback alias the profile
/// backfill tests use.
const PEER: &str = "localhost.localdomain";

fn allow_peer() {
    static ALLOW: Once = Once::new();
    ALLOW.call_once(|| {
        std::env::set_var("NODUS_ALLOW_INSECURE_PEERS", PEER);
        std::env::set_var("NODUS_ALLOW_PRIVATE_HOSTS", PEER);
    });
}

#[derive(Clone)]
struct Peer {
    base: String,
    notes_calls: Arc<AtomicUsize>,
}

async fn start_peer() -> (String, Arc<AtomicUsize>) {
    let listener = TcpListener::bind((PEER, 0))
        .await
        .expect("bind the peer listener");
    let port = listener.local_addr().expect("peer address").port();
    let base = format!("http://{PEER}:{port}");
    let notes_calls = Arc::new(AtomicUsize::new(0));
    let app = Router::new()
        .route("/api/notes/show", post(notes_show))
        .route("/api/emoji", post(misskey_emoji))
        .route("/notes/{id}", get(misskey_note))
        .route("/users/{name}", get(actor))
        .route("/users/{name}/followers", get(followers))
        .route("/users/{name}/following", get(following))
        .route("/users/{name}/outbox", get(outbox))
        .route("/users/{name}/statuses/{id}", get(ap_note))
        .route("/users/{name}/statuses/{id}/replies", get(ap_replies))
        .route("/users/{name}/statuses/{id}/likes", get(ap_likes))
        .with_state(Peer {
            base: base.clone(),
            notes_calls: Arc::clone(&notes_calls),
        });
    tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    (base, notes_calls)
}

async fn notes_show(
    State(peer): State<Peer>,
    Json(body): Json<Value>,
) -> (StatusCode, Json<Value>) {
    peer.notes_calls.fetch_add(1, Ordering::SeqCst);
    match body.get("noteId").and_then(Value::as_str) {
        Some("9abc") => (
            StatusCode::OK,
            Json(json!({
                "id": "9abc",
                "repliesCount": 4,
                "renoteCount": 15,
                "reactionCount": 28,
                "reactions": { "👍": 28 }
            })),
        ),
        Some("feed-emoji") => (
            StatusCode::OK,
            Json(json!({
                "id": "feed-emoji",
                "repliesCount": 1,
                "renoteCount": 2,
                "reactionCount": 3,
                "reactions": { ":blob@.:": 3 },
                "reactionEmojis": {
                    "blob@.": "https://cdn.remote.test/emoji/blob.webp"
                }
            })),
        ),
        Some("lookup-emoji") => (
            StatusCode::OK,
            Json(json!({
                "id": "lookup-emoji",
                "repliesCount": 0,
                "renoteCount": 0,
                "reactionCount": 2,
                "reactions": { ":local_blob@.:": 2 }
            })),
        ),
        Some("read-emoji") => (
            StatusCode::OK,
            Json(json!({
                "id": "read-emoji",
                "content": "<p>hello :read_emoji:</p>",
                "text": "hello :read_emoji:",
                "createdAt": "2024-01-01T00:00:00Z",
                "user": { "id": "alice", "username": "alice", "host": null },
                "repliesCount": 0,
                "renoteCount": 0,
                "reactionCount": 0
            })),
        ),
        _ => (StatusCode::NOT_FOUND, Json(json!({ "error": "not found" }))),
    }
}

async fn misskey_emoji(Json(body): Json<Value>) -> Json<Value> {
    let name = body.get("name").and_then(Value::as_str).unwrap_or_default();
    Json(json!({
        "name": name,
        "url": format!("https://social.test/media/emoji-{name}")
    }))
}

async fn misskey_note(State(peer): State<Peer>, Path(id): Path<String>) -> Json<Value> {
    Json(json!({
        "id": format!("{}/notes/{id}", peer.base),
        "type": "Note",
        "attributedTo": format!("{}/users/alice", peer.base),
        "content": "<p>post</p>"
    }))
}

async fn ap_note(
    State(peer): State<Peer>,
    Path((name, id)): Path<(String, String)>,
) -> Json<Value> {
    Json(json!({
        "id": format!("{}/users/{name}/statuses/{id}", peer.base),
        "type": "Note",
        "attributedTo": format!("{}/users/{name}", peer.base),
        "content": "<p>post</p>",
        "replies": format!("{}/users/{name}/statuses/{id}/replies", peer.base),
        "likes": { "id": format!("{}/users/{name}/statuses/{id}/likes", peer.base) },
        "shares": { "totalItems": 2 }
    }))
}

async fn ap_replies(
    State(peer): State<Peer>,
    Path((name, id)): Path<(String, String)>,
) -> Json<Value> {
    Json(json!({
        "id": format!("{}/users/{name}/statuses/{id}/replies", peer.base),
        "type": "OrderedCollection",
        "totalItems": 6
    }))
}

async fn ap_likes(
    State(peer): State<Peer>,
    Path((name, id)): Path<(String, String)>,
) -> Json<Value> {
    Json(json!({
        "id": format!("{}/users/{name}/statuses/{id}/likes", peer.base),
        "type": "OrderedCollection",
        "totalItems": 10
    }))
}

async fn actor(State(peer): State<Peer>, Path(name): Path<String>) -> Json<Value> {
    Json(json!({
        "id": format!("{}/users/{name}", peer.base),
        "type": "Person",
        "preferredUsername": name,
        "name": "Bob",
        "summary": "<p>Bio</p>",
        "followers": format!("{}/users/{name}/followers", peer.base),
        "following": format!("{}/users/{name}/following", peer.base),
        "outbox": format!("{}/users/{name}/outbox", peer.base)
    }))
}

async fn followers() -> Json<Value> {
    Json(json!({ "type": "OrderedCollection", "totalItems": 12 }))
}

async fn following() -> Json<Value> {
    Json(json!({ "type": "OrderedCollection", "totalItems": 34 }))
}

async fn outbox() -> Json<Value> {
    Json(json!({ "type": "OrderedCollection", "totalItems": 56 }))
}

async fn seed_remote(pool: &PgPool, base: &str, name: &str) -> String {
    seed_remote_on(pool, base, PEER, name).await
}

async fn seed_remote_on(pool: &PgPool, base: &str, domain: &str, name: &str) -> String {
    accounts::upsert_remote(
        pool,
        &RemoteAccount {
            uri: &format!("{base}/users/{name}"),
            username: name,
            domain,
            display_name: name,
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

async fn seed_note(pool: &PgPool, account_id: &str, uri: &str, parent: Option<&str>) -> String {
    statuses::upsert_remote(
        pool,
        &NewRemoteStatus {
            id: &nodus_server_core::Id::new().to_string(),
            account_id,
            uri,
            content: "post",
            content_html: "<p>post</p>",
            spoiler_text: "",
            sensitive: false,
            visibility: "public",
            in_reply_to_id: parent,
            in_reply_to_account_id: None,
            created_at: Utc::now(),
            language: None,
        },
    )
    .await
    .expect("seed remote note")
    .id
}

#[tokio::test]
async fn a_misskey_status_read_fetches_counts_once_within_the_ttl() {
    allow_peer();
    let (base, notes_calls) = start_peer().await;
    run_db_test(move |store, app| async move {
        let pool = store.pool();
        let alice = seed_remote(pool, &base, "alice").await;
        let status = seed_note(pool, &alice, &format!("{base}/notes/9abc"), None).await;

        let (code, body) = send_anon(&app, "GET", &format!("/api/v1/statuses/{status}")).await;
        assert_eq!(code.as_u16(), 200, "status read: {body}");
        let dto = json_of(&body);
        assert_eq!(dto["favourites_count"], 28);
        assert_eq!(dto["reblogs_count"], 15);
        assert_eq!(dto["replies_count"], 4);
        assert_eq!(notes_calls.load(Ordering::SeqCst), 1);

        let (code, body) = send_anon(&app, "GET", &format!("/api/v1/statuses/{status}")).await;
        assert_eq!(code.as_u16(), 200, "second status read: {body}");
        assert_eq!(json_of(&body)["favourites_count"], 28);
        assert_eq!(
            notes_calls.load(Ordering::SeqCst),
            1,
            "a second read inside the TTL is served from the stored row"
        );
    })
    .await;
}

#[tokio::test]
async fn a_misskey_reaction_map_is_stored_and_overlaid_by_local_reactions() {
    allow_peer();
    let (base, notes_calls) = start_peer().await;
    run_db_test(move |store, app| async move {
        let pool = store.pool();
        let alice = seed_remote(pool, &base, "alice").await;
        let status = seed_note(pool, &alice, &format!("{base}/notes/9abc"), None).await;

        let (code, body) = send_anon(&app, "GET", &format!("/api/v1/statuses/{status}")).await;
        assert_eq!(code.as_u16(), 200, "status read: {body}");
        let dto = json_of(&body);
        assert_eq!(
            dto["reactions"],
            json!([{ "reaction": "👍", "count": 28 }]),
            "notes/show's reaction map is stored and rendered"
        );

        let viewer = create_account(pool, "reaction-viewer").await;
        let token = create_token(pool, &viewer, &["read", "write"]).await;
        let (code, body) = send(
            &app,
            &token,
            "PUT",
            &format!("/api/v1/statuses/{status}/reaction"),
            Some(json!({ "reaction": "👍" })),
        )
        .await;
        assert_eq!(code.as_u16(), 200, "local reaction: {body}");

        let (code, body) = send_anon(&app, "GET", &format!("/api/v1/statuses/{status}")).await;
        assert_eq!(code.as_u16(), 200, "status read: {body}");
        assert_eq!(
            json_of(&body)["reactions"],
            json!([{ "reaction": "👍", "count": 29 }]),
            "the local account's reaction overlays the origin map"
        );
        let (code, body) =
            send_anon(&app, "GET", &format!("/api/v1/statuses/{status}/reactions")).await;
        assert_eq!(code.as_u16(), 200, "reaction list: {body}");
        assert_eq!(json_of(&body), json!([{ "reaction": "👍", "count": 29 }]));
        assert_eq!(
            notes_calls.load(Ordering::SeqCst),
            1,
            "the overlay read stayed inside the counts TTL"
        );
    })
    .await;
}

#[tokio::test]
async fn an_activitypub_status_read_follows_its_collection_links() {
    allow_peer();
    let (base, notes_calls) = start_peer().await;
    run_db_test(move |store, app| async move {
        let pool = store.pool();
        let alice = seed_remote(pool, &base, "alice").await;
        let uri = format!("{base}/users/alice/statuses/111");
        let status = seed_note(pool, &alice, &uri, None).await;

        let (code, body) = send_anon(&app, "GET", &format!("/api/v1/statuses/{status}")).await;
        assert_eq!(code.as_u16(), 200, "status read: {body}");
        let dto = json_of(&body);
        assert_eq!(dto["replies_count"], 6);
        assert_eq!(dto["favourites_count"], 10);
        assert_eq!(dto["reblogs_count"], 2);
        assert_eq!(
            notes_calls.load(Ordering::SeqCst),
            0,
            "a Mastodon-shaped URI does not ask Misskey first"
        );
    })
    .await;
}

#[tokio::test]
async fn a_thread_refreshes_status_counts_and_reply_author_profiles() {
    allow_peer();
    let (base, _) = start_peer().await;
    run_db_test(move |store, app| async move {
        let pool = store.pool();
        let local = create_account(pool, "root").await;
        let root = create_status(pool, &local, "root", "public", &[], &[]).await;
        let bob = seed_remote(pool, &base, "bob").await;
        let reply_uri = format!("{base}/users/bob/statuses/2");
        let reply = seed_note(pool, &bob, &reply_uri, Some(&root)).await;

        let (code, body) =
            send_anon(&app, "GET", &format!("/api/v1/statuses/{root}/context")).await;
        assert_eq!(code.as_u16(), 200, "context read: {body}");
        let context = json_of(&body);
        let descendant = &context["descendants"][0];
        assert_eq!(descendant["id"], reply);
        assert_eq!(descendant["favourites_count"], 10);
        assert_eq!(descendant["reblogs_count"], 2);
        assert_eq!(descendant["replies_count"], 6);
        assert_eq!(
            descendant["account"]["followers_count"], 12,
            "a reply author newly seen in a thread has its profile counts filled in"
        );
        assert_eq!(descendant["account"]["following_count"], 34);
        assert_eq!(descendant["account"]["statuses_count"], 56);
    })
    .await;
}

#[tokio::test]
async fn a_status_read_serves_stored_data_when_the_outbound_budget_is_full() {
    allow_peer();
    let (base, notes_calls) = start_peer().await;
    let budget = RemoteBudgetConfig {
        concurrency: 1,
        acquire_timeout: Duration::from_millis(20),
        ..RemoteBudgetConfig::default()
    };
    run_db_test_with_budget(budget, move |store, state, app| async move {
        let pool = store.pool();
        let alice = seed_remote(pool, &base, "alice").await;
        let status = seed_note(pool, &alice, &format!("{base}/notes/9abc"), None).await;
        remote_counts::save(
            pool,
            &status,
            &RemoteStatusCounts {
                favourites_count: Some(7),
                reblogs_count: Some(3),
                replies_count: Some(2),
                reactions: None,
                reaction_emojis: None,
            },
        )
        .await
        .expect("seed stored counts");
        sqlx::query("UPDATE status SET remote_counts_at = NULL WHERE id = $1")
            .bind(&status)
            .execute(pool)
            .await
            .expect("make counts due");
        let held = state
            .remote_budget()
            .acquire(PEER)
            .await
            .expect("hold the only outbound slot");

        let (code, body) = send_anon(&app, "GET", &format!("/api/v1/statuses/{status}")).await;
        assert_eq!(code.as_u16(), 200, "status read: {body}");
        let dto = json_of(&body);
        assert_eq!(dto["content"], "<p>post</p>");
        assert_eq!(
            dto["favourites_count"], 7,
            "stored counts are served: {dto}"
        );
        assert_eq!(dto["reblogs_count"], 3);
        assert_eq!(dto["replies_count"], 2);
        assert_eq!(
            notes_calls.load(Ordering::SeqCst),
            0,
            "no outbound request is made while the budget is full"
        );
        let stored = statuses::by_id(pool, &status)
            .await
            .expect("read status")
            .expect("status exists");
        assert!(
            !stored.remote_counts_failed,
            "a budget refusal must not record a peer failure"
        );
        drop(held);
    })
    .await;
}

#[tokio::test]
async fn a_profile_list_exposes_stored_counts_without_a_request_per_post() {
    allow_peer();
    let (base, notes_calls) = start_peer().await;
    run_db_test(move |store, app| async move {
        let pool = store.pool();
        let alice = seed_remote(pool, &base, "alice").await;
        accounts::save_remote_backfill(
            pool,
            &alice,
            &RemoteBackfill {
                followers_count: Some(12),
                following_count: Some(34),
                statuses_count: Some(1),
                ..RemoteBackfill::default()
            },
        )
        .await
        .expect("stamp profile");
        accounts::save_remote_outbox(pool, &alice, None, false)
            .await
            .expect("stamp outbox");
        let status = seed_note(pool, &alice, &format!("{base}/notes/9abc"), None).await;
        remote_counts::save(
            pool,
            &status,
            &RemoteStatusCounts {
                favourites_count: Some(28),
                reblogs_count: Some(15),
                replies_count: Some(4),
                reactions: None,
                reaction_emojis: None,
            },
        )
        .await
        .expect("seed stored counts");

        let (code, body) =
            send_anon(&app, "GET", &format!("/api/v1/accounts/{alice}/statuses")).await;
        assert_eq!(code.as_u16(), 200, "profile statuses: {body}");
        assert_eq!(json_of(&body)[0]["favourites_count"], 28);
        assert_eq!(
            notes_calls.load(Ordering::SeqCst),
            0,
            "a profile list must not ask the origin about every row"
        );
    })
    .await;
}

#[tokio::test]
async fn a_full_outbound_budget_truncates_the_thread_without_peer_failure() {
    let budget = RemoteBudgetConfig {
        concurrency: 1,
        acquire_timeout: Duration::from_millis(20),
        ..RemoteBudgetConfig::default()
    };
    run_db_test_with_budget(budget, |store, state, app| async move {
        let pool = store.pool();
        // An `https` origin passes the thread backfill's URL gate; the held slot denies the
        // fetch before any network lookup happens.
        let alice = seed_remote_on(pool, "https://remote.test", "remote.test", "alice").await;
        let root = seed_note(pool, &alice, "https://remote.test/notes/9abc", None).await;
        let reply = seed_note(pool, &alice, "https://remote.test/notes/2", Some(&root)).await;
        let held = state
            .remote_budget()
            .acquire("remote.test")
            .await
            .expect("hold the only outbound slot");

        let (code, body) =
            send_anon(&app, "GET", &format!("/api/v1/statuses/{root}/context")).await;
        assert_eq!(code.as_u16(), 200, "context read: {body}");
        let context = json_of(&body);
        assert_eq!(
            context["descendants"][0]["id"], reply,
            "stored replies are still served: {body}"
        );
        // The crawl is background work now: wait for its recorded attempt rather than
        // assuming it finished before the response returned.
        let deadline = tokio::time::Instant::now() + Duration::from_secs(8);
        let thread = loop {
            if let Some(state) = remote_thread_backfill::state(pool, &root)
                .await
                .expect("read thread state")
            {
                break state;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "timed out waiting for the background thread crawl state"
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        };
        assert!(
            !thread.failed,
            "a budget refusal is truncation, not a peer failure: {thread:?}"
        );
        assert!(
            !store
                .account(&alice)
                .await
                .expect("read author")
                .expect("author exists")
                .remote_backfill_failed,
            "a denied author refresh must not mark the profile failed"
        );
        assert_eq!(thread.last_error, None);
        let stored_reply = statuses::by_id(pool, &reply)
            .await
            .expect("read reply")
            .expect("reply exists");
        assert!(
            !stored_reply.remote_counts_failed,
            "a denied count refresh must not mark the reply failed"
        );
        drop(held);
    })
    .await;
}

#[tokio::test]
async fn a_timeline_page_loads_misskey_reactions_and_reaction_emojis_without_opening() {
    allow_peer();
    let (base, notes_calls) = start_peer().await;
    run_db_test(move |store, app| async move {
        let pool = store.pool();
        let alice = seed_remote(pool, &base, "alice").await;
        let status = seed_note(pool, &alice, &format!("{base}/notes/feed-emoji"), None).await;

        let (code, body) = send_anon(&app, "GET", "/api/v1/timelines/public").await;
        assert_eq!(code.as_u16(), 200, "timeline: {body}");
        let timeline = json_of(&body);
        let row = timeline
            .as_array()
            .expect("timeline array")
            .iter()
            .find(|item| item["id"] == status)
            .expect("seeded status on the timeline");
        assert_eq!(
            row["reactions"],
            json!([{ "reaction": ":blob@localhost.localdomain:", "count": 3 }]),
            "the timeline carries the Misskey reaction map: {row}"
        );
        assert!(
            row["emojis"].as_array().is_some_and(|emojis| {
                emojis.iter().any(|emoji| {
                    emoji["shortcode"] == "blob@localhost.localdomain"
                        && emoji["url"] == "https://cdn.remote.test/emoji/blob.webp"
                })
            }),
            "the timeline carries the reaction emoji picture: {row}"
        );
        assert_eq!(notes_calls.load(Ordering::SeqCst), 1);
    })
    .await;
}

#[tokio::test]
async fn a_misskey_local_reaction_gains_the_note_host_and_looks_up_its_emoji_url() {
    allow_peer();
    let (base, _notes_calls) = start_peer().await;
    run_db_test(move |store, app| async move {
        let pool = store.pool();
        let alice = seed_remote(pool, &base, "alice").await;
        let status = seed_note(pool, &alice, &format!("{base}/notes/lookup-emoji"), None).await;

        let (code, body) = send_anon(&app, "GET", &format!("/api/v1/statuses/{status}")).await;
        assert_eq!(code.as_u16(), 200, "status read: {body}");
        let dto = json_of(&body);
        assert_eq!(
            dto["reactions"],
            json!([{ "reaction": ":local_blob@localhost.localdomain:", "count": 2 }]),
            "the legacy @. key becomes the note host and is not left as the wrong host: {dto}"
        );
        assert!(
            dto["emojis"].as_array().is_some_and(|emojis| {
                emojis.iter().any(|emoji| {
                    emoji["shortcode"] == "local_blob@localhost.localdomain"
                        && emoji["url"] == "https://social.test/media/emoji-local_blob"
                })
            }),
            "the missing local reaction emoji URL is looked up and stored: {dto}"
        );
        let stored_map: Value =
            sqlx::query_scalar("SELECT remote_reaction_emojis FROM status WHERE id = $1")
                .bind(&status)
                .fetch_one(pool)
                .await
                .expect("read stored reaction emoji map");
        assert_eq!(
            stored_map
                .get("local_blob@localhost.localdomain")
                .and_then(Value::as_str),
            Some("https://social.test/media/emoji-local_blob"),
            "the canonical reaction emoji token is stored under the note host: {stored_map}"
        );
    })
    .await;
}

#[tokio::test]
async fn a_quoted_misskey_status_loads_its_reactions_without_opening_the_quote() {
    allow_peer();
    let (base, notes_calls) = start_peer().await;
    run_db_test(move |store, app| async move {
        let pool = store.pool();
        let alice = seed_remote(pool, &base, "alice").await;
        let uri = format!("{base}/notes/feed-emoji");
        let target = seed_note(pool, &alice, &uri, None).await;
        let author = create_account(pool, "quoter").await;
        let source = create_status(pool, &author, "quoting", "public", &[], &[]).await;
        nodus_server_store::quotes::save(pool, &source, Some(&target), &uri)
            .await
            .expect("store quote relation");

        let (code, body) =
            send_anon(&app, "GET", &format!("/api/v1/accounts/{author}/statuses")).await;
        assert_eq!(code.as_u16(), 200, "profile statuses: {body}");
        let profile = json_of(&body);
        let row = profile
            .as_array()
            .expect("profile array")
            .iter()
            .find(|item| item["id"] == source)
            .expect("quoting status on the profile");
        assert_eq!(
            row["quote"]["reactions"],
            json!([{ "reaction": ":blob@localhost.localdomain:", "count": 3 }]),
            "the quoted card carries the Misskey reaction map: {row}"
        );
        assert!(
            row["quote"]["emojis"].as_array().is_some_and(|emojis| {
                emojis.iter().any(|emoji| {
                    emoji["shortcode"] == "blob@localhost.localdomain"
                        && emoji["url"] == "https://cdn.remote.test/emoji/blob.webp"
                })
            }),
            "the quoted card carries the reaction emoji picture: {row}"
        );
        assert_eq!(notes_calls.load(Ordering::SeqCst), 1);
    })
    .await;
}

#[tokio::test]
async fn a_timeline_page_loads_activitypub_counts_without_opening() {
    allow_peer();
    let (base, notes_calls) = start_peer().await;
    run_db_test(move |store, app| async move {
        let pool = store.pool();
        let alice = seed_remote(pool, &base, "alice").await;
        let uri = format!("{base}/users/alice/statuses/feed-counts");
        let status = seed_note(pool, &alice, &uri, None).await;

        let (code, body) = send_anon(&app, "GET", "/api/v1/timelines/public").await;
        assert_eq!(code.as_u16(), 200, "timeline: {body}");
        let timeline = json_of(&body);
        let row = timeline
            .as_array()
            .expect("timeline array")
            .iter()
            .find(|item| item["id"] == status)
            .expect("seeded status on the timeline");
        assert_eq!(row["favourites_count"], 10, "likes collection: {row}");
        assert_eq!(row["reblogs_count"], 2, "inline shares total: {row}");
        assert_eq!(row["replies_count"], 6, "replies collection: {row}");
        assert_eq!(
            notes_calls.load(Ordering::SeqCst),
            0,
            "an ActivityPub note does not ask the Misskey endpoint"
        );
    })
    .await;
}

#[tokio::test]
async fn a_profile_page_loads_due_misskey_counts_without_opening() {
    allow_peer();
    let (base, notes_calls) = start_peer().await;
    run_db_test(move |store, app| async move {
        let pool = store.pool();
        let alice = seed_remote(pool, &base, "alice").await;
        let status = seed_note(pool, &alice, &format!("{base}/notes/feed-emoji"), None).await;

        let (code, body) =
            send_anon(&app, "GET", &format!("/api/v1/accounts/{alice}/statuses")).await;
        assert_eq!(code.as_u16(), 200, "profile statuses: {body}");
        let profile = json_of(&body);
        let row = profile
            .as_array()
            .expect("profile array")
            .iter()
            .find(|item| item["id"] == status)
            .expect("seeded status on the profile");
        assert_eq!(row["favourites_count"], 3, "reaction total: {row}");
        assert_eq!(row["reblogs_count"], 2, "renote count: {row}");
        assert_eq!(row["replies_count"], 1, "reply count: {row}");
        assert_eq!(notes_calls.load(Ordering::SeqCst), 1);
    })
    .await;
}

#[tokio::test]
async fn a_status_read_repairs_misskey_local_custom_emoji_without_losing_existing_rows() {
    allow_peer();
    let (base, _notes_calls) = start_peer().await;
    run_db_test(move |store, app| async move {
        let pool = store.pool();
        let alice = seed_remote(pool, &base, "alice").await;
        let uri = format!("{base}/notes/read-emoji");
        let status = statuses::upsert_remote(
            pool,
            &NewRemoteStatus {
                id: &nodus_server_core::Id::new().to_string(),
                account_id: &alice,
                uri: &uri,
                content: "hello :read_emoji: :kept:",
                content_html: "<p>hello :read_emoji: :kept:</p>",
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
        .expect("seed status with local emoji")
        .id;
        statuses::replace_emojis(
            pool,
            &status,
            &[statuses::StatusEmoji {
                shortcode: "kept".to_owned(),
                url: "https://social.test/media/kept-local".to_owned(),
            }],
        )
        .await
        .expect("seed existing emoji");

        let (code, body) = send_anon(&app, "GET", &format!("/api/v1/statuses/{status}")).await;
        assert_eq!(code.as_u16(), 200, "status read: {body}");
        let emojis = statuses::emojis_of(pool, &status)
            .await
            .expect("read repaired status emoji");
        assert_eq!(
            emojis,
            vec![
                statuses::StatusEmoji {
                    shortcode: "kept".to_owned(),
                    url: "https://social.test/media/kept-local".to_owned(),
                },
                statuses::StatusEmoji {
                    shortcode: "read_emoji".to_owned(),
                    url: "https://social.test/media/emoji-read_emoji".to_owned(),
                },
            ],
            "the read resolves the missing local emoji and keeps the stored local row"
        );
    })
    .await;
}
