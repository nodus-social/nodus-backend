//! Reactions on every status surface and the Nodus reaction endpoints on remote posts.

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
    create_account, create_status, create_token, expect_ok, json_of, run_db_test, send, send_anon,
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
            language: None,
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
                reaction_emojis: Some(
                    [
                        (
                            "blob_uooo@.".to_owned(),
                            "https://social.test/media/blob-uooo".to_owned(),
                        ),
                        (
                            "bare_emoji".to_owned(),
                            "https://social.test/media/bare-emoji".to_owned(),
                        ),
                    ]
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
                { "reaction": ":blob_uooo@remote.test:", "count": 18 },
                { "reaction": "❤", "count": 5 }
            ])
        );

        let (code, body) = send_anon(&app, "GET", &format!("/api/v1/statuses/{status}")).await;
        let dto = json_of(&expect_ok(code, &body, "remote status"));
        assert_eq!(dto["reactions"][0]["reaction"], ":blob_uooo@remote.test:");
        assert_eq!(dto["reactions"][0]["count"], 18);
        assert_eq!(dto["reactions"][1]["reaction"], "❤");
        assert_eq!(dto["reactions"][1]["count"], 5);
        let emoji_codes: Vec<&str> = dto["emojis"]
            .as_array()
            .expect("status emojis")
            .iter()
            .filter_map(|emoji| emoji["shortcode"].as_str())
            .collect();
        assert!(
            emoji_codes.contains(&"blob_uooo@remote.test"),
            "legacy @. reaction emoji shortcode is canonicalized: {dto}"
        );
        assert!(
            emoji_codes.contains(&"bare_emoji@remote.test"),
            "legacy bare reaction emoji shortcode gains the origin host: {dto}"
        );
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
                { "reaction": ":blob_uooo@remote.test:", "count": 18 },
                { "reaction": "❤", "count": 4 }
            ])
        );
    })
    .await;
}

#[tokio::test]
async fn a_reaction_also_favourites_the_status_and_notifies_once() {
    run_db_test(|store, app| async move {
        let pool = store.pool();
        let author = create_account(pool, "reaction-fav-author").await;
        let reactor = create_account(pool, "reaction-fav-reactor").await;
        let token = create_token(pool, &reactor, &["read", "write"]).await;
        let status =
            create_status(pool, &author, "react to favourite me", "public", &[], &[]).await;

        let (code, body) = send(
            &app,
            &token,
            "PUT",
            &format!("/api/v1/statuses/{status}/reaction"),
            Some(json!({ "reaction": "🔥" })),
        )
        .await;
        assert_eq!(code, StatusCode::OK, "reaction set: {body}");

        let (code, body) = send(
            &app,
            &token,
            "GET",
            &format!("/api/v1/statuses/{status}"),
            None,
        )
        .await;
        let dto = json_of(&expect_ok(code, &body, "reacted status"));
        assert_eq!(dto["favourites_count"], 1, "{dto}");
        assert_eq!(dto["favourited"], true, "{dto}");
        assert_eq!(dto["reactions"], json!([{ "reaction": "🔥", "count": 1 }]));
        let notices: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM notification WHERE kind = 'favourite' AND status_id = $1",
        )
        .bind(&status)
        .fetch_one(pool)
        .await
        .expect("count favourite notifications");
        assert_eq!(
            notices, 1,
            "the reaction notifies the author like a favourite"
        );
        let (code, body) = send(&app, &token, "GET", "/api/v1/favourites", None).await;
        let shelf = json_of(&expect_ok(code, &body, "favourites shelf"));
        assert!(
            shelf
                .as_array()
                .is_some_and(|items| items.iter().any(|item| item["id"] == status)),
            "the reacted status appears in the favourites shelf: {shelf}"
        );

        // Repeating the same reaction is idempotent: one favourite and one notice.
        let (code, body) = send(
            &app,
            &token,
            "PUT",
            &format!("/api/v1/statuses/{status}/reaction"),
            Some(json!({ "reaction": "🔥" })),
        )
        .await;
        assert_eq!(code, StatusCode::OK, "reaction repeated: {body}");
        let notices: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM notification WHERE kind = 'favourite' AND status_id = $1",
        )
        .bind(&status)
        .fetch_one(pool)
        .await
        .expect("count favourite notifications");
        assert_eq!(notices, 1, "a repeated reaction does not notify twice");

        // Removing the reaction removes the favourite.
        let (code, body) = send(
            &app,
            &token,
            "DELETE",
            &format!("/api/v1/statuses/{status}/reaction"),
            None,
        )
        .await;
        assert_eq!(code, StatusCode::OK, "reaction delete: {body}");
        let (code, body) = send(
            &app,
            &token,
            "GET",
            &format!("/api/v1/statuses/{status}"),
            None,
        )
        .await;
        let dto = json_of(&expect_ok(code, &body, "unreacted status"));
        assert_eq!(dto["favourites_count"], 0, "{dto}");
        assert_eq!(dto["favourited"], false, "{dto}");
        let (code, body) = send(&app, &token, "GET", "/api/v1/favourites", None).await;
        let shelf = json_of(&expect_ok(code, &body, "favourites shelf after delete"));
        assert!(
            shelf
                .as_array()
                .is_some_and(|items| items.iter().all(|item| item["id"] != status)),
            "removing the reaction removes it from favourites: {shelf}"
        );
    })
    .await;
}

#[tokio::test]
async fn misskey_note_reaction_also_favourites_the_note() {
    run_db_test(|store, app| async move {
        let author = create_account(store.pool(), "mk-fav-author").await;
        let author_token =
            create_token(store.pool(), &author, &["read", "write", "write:statuses"]).await;
        let reactor = create_account(store.pool(), "mk-fav-reactor").await;
        let token = create_token(store.pool(), &reactor, &["read", "write"]).await;
        let (code, body) = send(
            &app,
            &author_token,
            "POST",
            "/api/notes/create",
            Some(json!({
                "i": author_token,
                "text": "misskey react fav",
                "visibility": "public"
            })),
        )
        .await;
        let note = json_of(&expect_ok(code, &body, "notes/create"));
        let note_id = note["id"].as_str().expect("note id").to_owned();
        let status_id = nodus_server_store::external_ids::resolve(store.pool(), "status", &note_id)
            .await
            .expect("resolve note status id")
            .expect("note has a status id");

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
            "GET",
            &format!("/api/v1/statuses/{status_id}"),
            None,
        )
        .await;
        let dto = json_of(&expect_ok(code, &body, "reacted note status"));
        assert_eq!(dto["favourites_count"], 1, "{dto}");
        assert_eq!(dto["favourited"], true, "{dto}");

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
            "GET",
            &format!("/api/v1/statuses/{status_id}"),
            None,
        )
        .await;
        let dto = json_of(&expect_ok(code, &body, "unreacted note status"));
        assert_eq!(dto["favourites_count"], 0, "{dto}");
        assert_eq!(dto["favourited"], false, "{dto}");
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
