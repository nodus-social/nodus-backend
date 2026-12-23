//! Issue #33: four federation and visibility gaps.
//!
//! Each case is one of the bugs the issue named: a private or direct delete that never
//! left the instance, a federated vote counted on a poll the voter could not see, a boost
//! that stayed in the cached home timeline after it was withdrawn, and a reply that
//! confirmed an invisible post by naming it.

mod support;

#[path = "reactions/sign.rs"]
mod sign;

use std::sync::Arc;

use axum::http::StatusCode;
use axum::Router;
use serde_json::{json, Value};
use sqlx::PgPool;

use nodus_server_api::home::{HomeCache, HomeShards, MemoryHomeCache};
use nodus_server_api::root_router;
use nodus_server_store::accounts::{self, RemoteAccount};

use sign::{generate_keypair, post_signed_inbox, seed_signer, SIGNER};
use support::{
    create_account, create_status, create_token, expect_ok, follow, json_of, run_db_test,
    run_home_db_test, send,
};

/// A follower on another instance, reached through `inbox`.
async fn remote_account(pool: &PgPool, label: &str, inbox: &str) -> String {
    accounts::upsert_remote(
        pool,
        &RemoteAccount {
            uri: &format!("https://remote.test/users/{label}"),
            username: label,
            domain: "remote.test",
            display_name: label,
            note: "",
            avatar_url: None,
            header_url: None,
            inbox_url: Some(&format!("https://remote.test/users/{label}/inbox")),
            shared_inbox_url: Some(inbox),
            public_key_pem: None,
            locked: false,
            bot: false,
        },
    )
    .await
    .expect("remote account")
    .id
}

/// The inboxes a `Delete` for `status_id` was queued to.
async fn delete_inboxes(pool: &PgPool, status_id: &str) -> Vec<String> {
    sqlx::query_scalar(
        "SELECT inbox_url FROM federation_delivery \
          WHERE activity->>'type' = 'Delete' AND activity->'object'->>'id' = $1 \
          ORDER BY inbox_url",
    )
    .bind(format!("https://social.test/statuses/{status_id}"))
    .fetch_all(pool)
    .await
    .expect("queued deletes")
}

#[tokio::test]
async fn a_private_or_direct_delete_reaches_the_inboxes_the_post_reached() {
    run_db_test(|store, app| async move {
        let pool = store.pool().clone();
        let author = create_account(&pool, "author").await;
        let token = create_token(&pool, &author, &["read", "write:statuses"]).await;
        let first = remote_account(&pool, "first", "https://first.test/inbox").await;
        let second = remote_account(&pool, "second", "https://second.test/inbox").await;
        follow(&pool, &first, &author).await;
        follow(&pool, &second, &author).await;

        // A private post went to both followers, so its delete has to reach both as well.
        let (status, body) = send(
            &app,
            &token,
            "POST",
            "/api/v1/statuses",
            Some(json!({ "status": "for my followers", "visibility": "private" })),
        )
        .await;
        let private = json_of(&expect_ok(status, &body, "POST /api/v1/statuses"))["id"]
            .as_str()
            .expect("id")
            .to_owned();
        let (status, body) = send(
            &app,
            &token,
            "DELETE",
            &format!("/api/v1/statuses/{private}"),
            None,
        )
        .await;
        expect_ok(status, &body, "DELETE /api/v1/statuses/{id}");
        assert_eq!(
            delete_inboxes(&pool, &private).await,
            [
                "https://first.test/inbox".to_owned(),
                "https://second.test/inbox".to_owned()
            ],
            "a private delete must reach every follower the post reached"
        );

        // A direct post reaches the account it names and no follower, delete included.
        let dm = create_status(
            &pool,
            &author,
            "just for the second",
            "direct",
            std::slice::from_ref(&second),
            &[],
        )
        .await;
        let (status, body) = send(
            &app,
            &token,
            "DELETE",
            &format!("/api/v1/statuses/{dm}"),
            None,
        )
        .await;
        expect_ok(status, &body, "DELETE /api/v1/statuses/{id}");
        assert_eq!(
            delete_inboxes(&pool, &dm).await,
            ["https://second.test/inbox".to_owned()],
            "a direct delete must reach the named account and no follower"
        );
    })
    .await;
}

/// A `Create` naming one option of a poll, which is how a peer votes.
fn vote_note(status_url: &str, option: usize, label: &str) -> Value {
    json!({
        "@context": "https://www.w3.org/ns/activitystreams",
        "id": format!("{SIGNER}/votes/{label}"),
        "type": "Create",
        "actor": SIGNER,
        "object": {
            "id": format!("{SIGNER}/notes/{label}"),
            "type": "Note",
            "attributedTo": SIGNER,
            "content": "<p>vote</p>",
            "published": "2026-01-01T00:00:00Z",
            "inReplyTo": format!("{status_url}#option-{option}"),
        },
    })
}

async fn votes(pool: &PgPool, status_id: &str) -> i64 {
    sqlx::query_scalar(
        "SELECT count(*) FROM poll_vote v JOIN poll p ON p.id = v.poll_id \
          WHERE p.status_id = $1",
    )
    .bind(status_id)
    .fetch_one(pool)
    .await
    .expect("count votes")
}

#[tokio::test]
async fn a_federated_vote_on_a_poll_the_voter_cannot_see_is_refused() {
    run_db_test(|store, app| async move {
        let pool = store.pool().clone();
        let author = create_account(&pool, "author").await;
        let token = create_token(&pool, &author, &["read", "write:statuses"]).await;
        let (key, pem) = generate_keypair();
        seed_signer(&pool, SIGNER, &pem).await;
        let voter = accounts::by_uri(&pool, SIGNER)
            .await
            .expect("look up the voter")
            .expect("seeded voter")
            .id;

        let (status, body) = send(
            &app,
            &token,
            "POST",
            "/api/v1/statuses",
            Some(json!({
                "status": "which one",
                "visibility": "private",
                "poll": { "options": ["yes", "no"], "expires_in": 3600 },
            })),
        )
        .await;
        let poll_status = json_of(&expect_ok(status, &body, "POST /api/v1/statuses"))["id"]
            .as_str()
            .expect("id")
            .to_owned();
        let url = format!("https://social.test/statuses/{poll_status}");

        // A stranger to the author cannot open the post, so it cannot vote on it either.
        let (code, body) = post_signed_inbox(&app, &key, &vote_note(&url, 0, "stranger")).await;
        assert_eq!(code, StatusCode::ACCEPTED, "{body}");
        assert_eq!(
            votes(&pool, &poll_status).await,
            0,
            "a vote on a poll the voter cannot see must not be counted"
        );
        let updates: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM federation_delivery WHERE activity->>'type' = 'Update'",
        )
        .fetch_one(&pool)
        .await
        .expect("count updates");
        assert_eq!(updates, 0, "a refused vote must not announce a tally");
        assert!(
            nodus_server_store::statuses::by_uri(&pool, &format!("{SIGNER}/notes/stranger"))
                .await
                .expect("look up the note")
                .is_none(),
            "a refused vote must not be stored as a reply either"
        );

        // Once the voter follows the author the same note counts, as it always did.
        follow(&pool, &voter, &author).await;
        let (code, body) = post_signed_inbox(&app, &key, &vote_note(&url, 0, "follower")).await;
        assert_eq!(code, StatusCode::ACCEPTED, "{body}");
        assert_eq!(
            votes(&pool, &poll_status).await,
            1,
            "a follower's vote on a private poll must count"
        );
    })
    .await;
}

fn memory_caches() -> Vec<Arc<dyn HomeCache>> {
    vec![Arc::new(MemoryHomeCache::new()) as Arc<dyn HomeCache>]
}

async fn cached(home: &Arc<HomeShards>, account: &str) -> Vec<String> {
    home.shard(account)
        .range(account, home.cap())
        .await
        .expect("read the cached timeline")
}

async fn post(app: &Router, token: &str, text: &str) -> String {
    let (status, body) = send(
        app,
        token,
        "POST",
        "/api/v1/statuses",
        Some(json!({ "status": text, "visibility": "public" })),
    )
    .await;
    json_of(&expect_ok(status, &body, "POST /api/v1/statuses"))["id"]
        .as_str()
        .expect("id")
        .to_owned()
}

#[tokio::test]
async fn unreblogging_evicts_the_boost_from_cached_home_timelines() {
    run_home_db_test(memory_caches(), |store, state, home| async move {
        let pool = store.pool().clone();
        let author = create_account(&pool, "author").await;
        let booster = create_account(&pool, "booster").await;
        let reader = create_account(&pool, "reader").await;
        follow(&pool, &reader, &booster).await;
        let author_token = create_token(&pool, &author, &["read", "write:statuses"]).await;
        let booster_token = create_token(&pool, &booster, &["read", "write:statuses"]).await;
        let app = root_router(state.clone());

        let original = post(&app, &author_token, "boost me").await;
        let (status, body) = send(
            &app,
            &booster_token,
            "POST",
            &format!("/api/v1/statuses/{original}/reblog"),
            None,
        )
        .await;
        let boost = json_of(&expect_ok(status, &body, "reblog"))["id"]
            .as_str()
            .expect("id")
            .to_owned();
        assert_eq!(
            cached(&home, &reader).await,
            std::slice::from_ref(&boost),
            "the boost is fanned out to the booster's followers"
        );

        let (status, body) = send(
            &app,
            &booster_token,
            "DELETE",
            &format!("/api/v1/statuses/{original}/reblog"),
            None,
        )
        .await;
        expect_ok(status, &body, "DELETE /api/v1/statuses/{id}/reblog");
        assert!(
            cached(&home, &reader).await.is_empty(),
            "a withdrawn boost must leave the cached home timeline"
        );
    })
    .await;
}

#[tokio::test]
async fn replying_to_a_post_the_author_cannot_see_is_not_found() {
    run_db_test(|store, app| async move {
        let pool = store.pool().clone();
        let author = create_account(&pool, "author").await;
        let stranger = create_account(&pool, "stranger").await;
        let author_token = create_token(&pool, &author, &["read", "write:statuses"]).await;
        let stranger_token = create_token(&pool, &stranger, &["read", "write:statuses"]).await;

        let (status, body) = send(
            &app,
            &author_token,
            "POST",
            "/api/v1/statuses",
            Some(json!({ "status": "a secret", "visibility": "private" })),
        )
        .await;
        let private = json_of(&expect_ok(status, &body, "POST /api/v1/statuses"))["id"]
            .as_str()
            .expect("id")
            .to_owned();

        let (status, body) = send(
            &app,
            &stranger_token,
            "POST",
            "/api/v1/statuses",
            Some(json!({ "status": "let me in", "in_reply_to_id": private })),
        )
        .await;
        assert_eq!(
            status,
            StatusCode::NOT_FOUND,
            "a reply must not confirm an invisible post: {body}"
        );
        assert!(
            !body.contains(&author),
            "the refusal must not name the post's author: {body}"
        );
        let replies: i64 =
            sqlx::query_scalar("SELECT count(*) FROM status WHERE in_reply_to_id = $1")
                .bind(&private)
                .fetch_one(&pool)
                .await
                .expect("count replies");
        assert_eq!(
            replies, 0,
            "no reply may be written against a parent the author cannot see"
        );

        // Following the author opens the private post, and the same reply goes through.
        follow(&pool, &stranger, &author).await;
        let (status, body) = send(
            &app,
            &stranger_token,
            "POST",
            "/api/v1/statuses",
            Some(json!({ "status": "now I can see it", "in_reply_to_id": private })),
        )
        .await;
        let reply = json_of(&expect_ok(status, &body, "POST /api/v1/statuses"));
        assert_eq!(reply["in_reply_to_id"], private);
        assert_eq!(reply["in_reply_to_account_id"], author);

        // A direct message is nobody else's to answer, follower or not.
        let dm = create_status(&pool, &author, "a direct message", "direct", &[], &[]).await;
        let (status, body) = send(
            &app,
            &stranger_token,
            "POST",
            "/api/v1/statuses",
            Some(json!({ "status": "peeking", "in_reply_to_id": dm })),
        )
        .await;
        assert_eq!(
            status,
            StatusCode::NOT_FOUND,
            "a direct message must stay unanswerable by a stranger: {body}"
        );
    })
    .await;
}
