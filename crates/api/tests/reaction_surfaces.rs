//! Reactions on every status surface, the Nodus reaction endpoints on remote posts, and
//! the `EmojiReact` activities a remote peer is owed.

mod support;

use axum::http::StatusCode;
use chrono::Utc;
use nodus_server_core::Id;
use nodus_server_store::accounts::{self, RemoteAccount};
use nodus_server_store::remote_counts::{self, RemoteStatusCounts};
use nodus_server_store::statuses::{self, NewRemoteStatus};
use serde_json::{json, Value};
use sqlx::PgPool;

use support::{
    create_account, create_status, create_token, expect_ok, follow, json_of, run_db_test, send,
    send_anon,
};

async fn remote_account(pool: &PgPool, name: &str, inbox: &str) -> String {
    accounts::upsert_remote(
        pool,
        &RemoteAccount {
            uri: &format!("https://remote.test/users/{name}"),
            username: name,
            domain: "remote.test",
            display_name: name,
            note: "",
            avatar_url: None,
            header_url: None,
            inbox_url: Some(inbox),
            shared_inbox_url: None,
            public_key_pem: None,
            locked: false,
            bot: false,
        },
    )
    .await
    .expect("seed remote account")
    .id
}

async fn remote_post(pool: &PgPool, account_id: &str, uri: &str) -> String {
    let id = Id::new().to_string();
    statuses::upsert_remote(
        pool,
        &NewRemoteStatus {
            id: &id,
            account_id,
            uri,
            content: "remote note",
            content_html: "<p>remote note</p>",
            spoiler_text: "",
            sensitive: false,
            visibility: "public",
            in_reply_to_id: None,
            in_reply_to_account_id: None,
            created_at: Utc::now(),
        },
    )
    .await
    .expect("seed remote note")
    .id
}

fn reaction_count(status: &Value) -> i64 {
    status["reactions"]
        .as_array()
        .and_then(|items| items.first())
        .and_then(|item| item["count"].as_i64())
        .unwrap_or_default()
}

#[tokio::test]
async fn merged_reactions_appear_on_status_timeline_profile_and_context() {
    run_db_test(|store, app| async move {
        let pool = store.pool();
        let author = create_account(pool, "surface-author").await;
        let reactor = create_account(pool, "surface-reactor").await;
        let root = create_status(pool, &author, "root", "public", &[], &[]).await;
        let reply = create_status(pool, &author, "reply", "public", &[], &[]).await;
        sqlx::query("UPDATE status SET in_reply_to_id = $2 WHERE id = $1")
            .bind(&reply)
            .bind(&root)
            .execute(pool)
            .await
            .expect("link reply");
        statuses::set_reaction(pool, &root, &reactor, "⭐")
            .await
            .expect("root reaction");
        statuses::set_reaction(pool, &reply, &reactor, "🔥")
            .await
            .expect("reply reaction");

        let (code, body) = send_anon(&app, "GET", &format!("/api/v1/statuses/{root}")).await;
        let status = json_of(&expect_ok(code, &body, "status"));
        assert_eq!(status["reactions"][0]["reaction"], "⭐");
        assert_eq!(reaction_count(&status), 1);

        let (code, body) = send_anon(&app, "GET", "/api/v1/timelines/public").await;
        let timeline = json_of(&expect_ok(code, &body, "public timeline"));
        let timeline_root = timeline
            .as_array()
            .expect("timeline array")
            .iter()
            .find(|item| item["id"] == root)
            .expect("root on public timeline");
        assert_eq!(timeline_root["reactions"][0]["reaction"], "⭐");

        let (code, body) =
            send_anon(&app, "GET", &format!("/api/v1/accounts/{author}/statuses")).await;
        let profile = json_of(&expect_ok(code, &body, "account statuses"));
        let profile_root = profile
            .as_array()
            .expect("profile array")
            .iter()
            .find(|item| item["id"] == root)
            .expect("root on profile");
        assert_eq!(profile_root["reactions"][0]["reaction"], "⭐");

        let (code, body) =
            send_anon(&app, "GET", &format!("/api/v1/statuses/{root}/context")).await;
        let context = json_of(&expect_ok(code, &body, "context"));
        assert_eq!(context["descendants"][0]["id"], reply);
        assert_eq!(context["descendants"][0]["reactions"][0]["reaction"], "🔥");
    })
    .await;
}

#[tokio::test]
async fn nodus_reactions_on_a_remote_post_merge_with_the_origin_map() {
    run_db_test(|store, app| async move {
        let pool = store.pool();
        let author = remote_account(pool, "alice", "https://remote.test/users/alice/inbox").await;
        let status = remote_post(pool, &author, "https://remote.test/notes/merged").await;
        remote_counts::save(
            pool,
            &status,
            &RemoteStatusCounts {
                favourites_count: Some(22),
                reblogs_count: Some(1),
                replies_count: Some(0),
                reactions: Some(
                    [("❤".to_owned(), 4), (":blob_uooo@.:".to_owned(), 18)]
                        .into_iter()
                        .collect(),
                ),
            },
        )
        .await
        .expect("seed remote map");

        let reactor = create_account(pool, "remote-reactor").await;
        let token = create_token(pool, &reactor, &["read", "write"]).await;
        let (code, body) = send(
            &app,
            &token,
            "PUT",
            &format!("/api/v1/statuses/{status}/reaction"),
            Some(json!({ "reaction": "❤" })),
        )
        .await;
        assert_eq!(code, StatusCode::OK, "reaction set: {body}");

        let (code, body) =
            send_anon(&app, "GET", &format!("/api/v1/statuses/{status}/reactions")).await;
        assert_eq!(
            json_of(&expect_ok(code, &body, "merged reactions")),
            json!([
                { "reaction": ":blob_uooo@.:", "count": 18 },
                { "reaction": "❤", "count": 5 }
            ])
        );

        let (code, body) = send_anon(&app, "GET", &format!("/api/v1/statuses/{status}")).await;
        let dto = json_of(&expect_ok(code, &body, "remote status"));
        assert_eq!(dto["reactions"][0]["reaction"], ":blob_uooo@.:");
        assert_eq!(dto["reactions"][0]["count"], 18);
        assert_eq!(dto["reactions"][1]["reaction"], "❤");
        assert_eq!(dto["reactions"][1]["count"], 5);
        assert_eq!(
            dto["favourites_count"], 22,
            "Mastodon favourite semantics stay the origin count"
        );

        let (code, body) = send(
            &app,
            &token,
            "DELETE",
            &format!("/api/v1/statuses/{status}/reaction"),
            None,
        )
        .await;
        assert_eq!(code, StatusCode::OK, "reaction delete: {body}");
        let (code, body) =
            send_anon(&app, "GET", &format!("/api/v1/statuses/{status}/reactions")).await;
        assert_eq!(
            json_of(&expect_ok(code, &body, "reactions after delete")),
            json!([
                { "reaction": ":blob_uooo@.:", "count": 18 },
                { "reaction": "❤", "count": 4 }
            ])
        );
    })
    .await;
}

#[tokio::test]
async fn a_reaction_on_a_local_post_queues_an_idempotent_emoji_react_and_undo() {
    run_db_test(|store, app| async move {
        let pool = store.pool();
        let author = create_account(pool, "outbox-author").await;
        let follower = remote_account(pool, "follower", "https://remote.test/inbox").await;
        follow(pool, &follower, &author).await;
        let status = create_status(pool, &author, "react to me", "public", &[], &[]).await;
        let token = create_token(pool, &author, &["read", "write"]).await;

        let (code, body) = send(
            &app,
            &token,
            "PUT",
            &format!("/api/v1/statuses/{status}/reaction"),
            Some(json!({ "reaction": "👍" })),
        )
        .await;
        assert_eq!(code, StatusCode::OK, "reaction set: {body}");
        let first: Vec<Value> = sqlx::query_scalar(
            "SELECT activity FROM federation_delivery \
              WHERE inbox_url = 'https://remote.test/inbox' ORDER BY created_at",
        )
        .fetch_all(pool)
        .await
        .expect("reaction deliveries");
        assert_eq!(
            first.len(),
            1,
            "one follower inbox, one EmojiReact: {first:?}"
        );
        assert_eq!(first[0]["type"], "EmojiReact");
        assert_eq!(first[0]["content"], "👍");
        assert_eq!(
            first[0]["object"],
            format!("https://social.test/statuses/{status}")
        );
        assert!(first[0]["id"]
            .as_str()
            .is_some_and(|id| id.contains("emoji-reacts")));

        // Repeating the same reaction is the same activity id and must not queue twice.
        let (code, _) = send(
            &app,
            &token,
            "PUT",
            &format!("/api/v1/statuses/{status}/reaction"),
            Some(json!({ "reaction": "👍" })),
        )
        .await;
        assert_eq!(code, StatusCode::OK);
        let repeated: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM federation_delivery \
              WHERE inbox_url = 'https://remote.test/inbox'",
        )
        .fetch_one(pool)
        .await
        .expect("count deliveries");
        assert_eq!(repeated, 1, "a retried EmojiReact must dedupe");

        let (code, body) = send(
            &app,
            &token,
            "DELETE",
            &format!("/api/v1/statuses/{status}/reaction"),
            None,
        )
        .await;
        assert_eq!(code, StatusCode::OK, "reaction delete: {body}");
        let activities: Vec<Value> = sqlx::query_scalar(
            "SELECT activity FROM federation_delivery \
              WHERE inbox_url = 'https://remote.test/inbox' ORDER BY created_at",
        )
        .fetch_all(pool)
        .await
        .expect("reaction deliveries");
        let undo = activities
            .iter()
            .find(|activity| activity["type"] == "Undo")
            .expect("Undo(EmojiReact) queued");
        assert_eq!(undo["object"]["type"], "EmojiReact");
        assert_eq!(undo["object"]["content"], "👍");
        assert_eq!(undo["object"]["id"], first[0]["id"]);
        assert!(undo["id"].as_str().is_some_and(|id| id.contains("undoes")));
    })
    .await;
}

#[tokio::test]
async fn a_reaction_on_a_remote_post_reaches_its_remote_author() {
    run_db_test(|store, app| async move {
        let pool = store.pool();
        let author = remote_account(pool, "bob", "https://remote.test/users/bob/inbox").await;
        let status = remote_post(pool, &author, "https://remote.test/notes/9").await;
        let reactor = create_account(pool, "local-reactor").await;
        let token = create_token(pool, &reactor, &["read", "write"]).await;

        let (code, body) = send(
            &app,
            &token,
            "PUT",
            &format!("/api/v1/statuses/{status}/reaction"),
            Some(json!({ "reaction": ":blob_uooo@remote.test:" })),
        )
        .await;
        assert_eq!(code, StatusCode::OK, "remote reaction set: {body}");
        let queued: Vec<Value> = sqlx::query_scalar(
            "SELECT activity FROM federation_delivery \
              WHERE inbox_url = 'https://remote.test/users/bob/inbox'",
        )
        .fetch_all(pool)
        .await
        .expect("remote author deliveries");
        assert_eq!(queued.len(), 1, "the remote author gets one EmojiReact");
        assert_eq!(queued[0]["type"], "EmojiReact");
        assert_eq!(queued[0]["content"], ":blob_uooo@remote.test:");
        assert_eq!(queued[0]["object"], "https://remote.test/notes/9");
    })
    .await;
}

#[tokio::test]
async fn misskey_note_dto_counts_the_merged_reaction_map() {
    run_db_test(|store, app| async move {
        let author = create_account(store.pool(), "mk-author").await;
        let token = create_token(store.pool(), &author, &["read", "write", "write:statuses"]).await;
        let (code, body) = send(
            &app,
            &token,
            "POST",
            "/api/notes/create",
            Some(json!({ "i": token, "text": "misskey note", "visibility": "public" })),
        )
        .await;
        let note = json_of(&expect_ok(code, &body, "notes/create"));
        let note_id = note["id"].as_str().expect("note id").to_owned();

        let (code, body) = send(
            &app,
            &token,
            "POST",
            "/api/notes/reactions/create",
            Some(json!({ "i": token, "noteId": note_id, "reaction": "👍" })),
        )
        .await;
        assert_eq!(code, StatusCode::OK, "misskey reaction create: {body}");

        let (code, body) = send(
            &app,
            &token,
            "POST",
            "/api/notes/show",
            Some(json!({ "i": token, "noteId": note_id })),
        )
        .await;
        let shown = json_of(&expect_ok(code, &body, "notes/show"));
        assert_eq!(shown["reactions"]["👍"], 1);
        assert_eq!(shown["reactionCount"], 1);

        let (code, body) = send(
            &app,
            &token,
            "POST",
            "/api/notes/reactions/delete",
            Some(json!({ "i": token, "noteId": note_id })),
        )
        .await;
        assert_eq!(code, StatusCode::OK, "misskey reaction delete: {body}");
        let (code, body) = send(
            &app,
            &token,
            "POST",
            "/api/notes/show",
            Some(json!({ "i": token, "noteId": note_id })),
        )
        .await;
        let shown = json_of(&expect_ok(code, &body, "notes/show after delete"));
        assert!(shown["reactions"]
            .as_object()
            .is_some_and(serde_json::Map::is_empty));
        assert_eq!(shown["reactionCount"], 0);
    })
    .await;
}
