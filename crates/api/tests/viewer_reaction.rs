//! The signed-in viewer's own reaction on status DTOs.

mod support;

use axum::http::StatusCode;
use serde_json::{json, Value};
use sqlx::PgPool;

use nodus_server_store::{quotes, statuses};

use support::{
    create_account, create_status, create_token, expect_ok, follow, json_of, run_db_test, send,
    send_anon,
};

/// A reaction the viewer wrote through the API is stored in its canonical form, and both the
/// single-status read and its page views return that key exactly as stored.
async fn set_reaction(app: &axum::Router, token: &str, status_id: &str, reaction: &str) {
    let (status, body) = send(
        app,
        token,
        "PUT",
        &format!("/api/v1/statuses/{status_id}/reaction"),
        Some(json!({ "reaction": reaction })),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "set reaction: {body}");
}

fn status_in<'a>(items: &'a Value, id: &str) -> &'a Value {
    items
        .as_array()
        .expect("status array")
        .iter()
        .find(|item| item["id"] == id)
        .unwrap_or_else(|| panic!("status {id} absent from {items}"))
}

async fn profile_page(app: &axum::Router, token: Option<&str>, author: &str) -> Value {
    let path = format!("/api/v1/pages/profile/{author}");
    let (status, body) = match token {
        Some(token) => send(app, token, "GET", &path, None).await,
        None => send_anon(app, "GET", &path).await,
    };
    json_of(&expect_ok(status, &body, &path))
}

#[tokio::test]
async fn a_single_status_shows_only_the_viewers_own_reaction_key() {
    run_db_test(|store, app| async move {
        let pool = store.pool();
        let author = create_account(pool, "viewer-reaction-author").await;
        let viewer = create_account(pool, "viewer-reaction-viewer").await;
        let other = create_account(pool, "viewer-reaction-other").await;
        let quiet = create_account(pool, "viewer-reaction-quiet").await;
        let status = create_status(pool, &author, "react to me", "public", &[], &[]).await;
        let viewer_token = create_token(pool, &viewer, &["read", "write"]).await;
        let other_token = create_token(pool, &other, &["read", "write"]).await;
        let quiet_token = create_token(pool, &quiet, &["read"]).await;

        set_reaction(&app, &viewer_token, &status, ":blob@remote.example:").await;
        set_reaction(&app, &other_token, &status, "🔥").await;

        let (code, body) = send(
            &app,
            &viewer_token,
            "GET",
            &format!("/api/v1/statuses/{status}"),
            None,
        )
        .await;
        let dto = json_of(&expect_ok(code, &body, "viewer's status"));
        assert_eq!(
            dto["viewer_reaction"], ":blob@remote.example:",
            "the stored canonical key is returned unchanged: {dto}"
        );

        let (code, body) = send(
            &app,
            &other_token,
            "GET",
            &format!("/api/v1/statuses/{status}"),
            None,
        )
        .await;
        let dto = json_of(&expect_ok(code, &body, "other viewer's status"));
        assert_eq!(
            dto["viewer_reaction"], "🔥",
            "another viewer sees its own key"
        );

        let (code, body) = send(
            &app,
            &quiet_token,
            "GET",
            &format!("/api/v1/statuses/{status}"),
            None,
        )
        .await;
        let dto = json_of(&expect_ok(code, &body, "signed-in non-reactor's status"));
        assert!(
            dto.get("viewer_reaction").is_none(),
            "an unreacted signed-in viewer gets no field: {dto}"
        );

        let (code, body) = send_anon(&app, "GET", &format!("/api/v1/statuses/{status}")).await;
        let dto = json_of(&expect_ok(code, &body, "anonymous status"));
        assert!(
            dto.get("viewer_reaction").is_none(),
            "a signed-out reader gets no field: {dto}"
        );
    })
    .await;
}

#[tokio::test]
async fn pages_and_timelines_carry_the_viewers_own_reaction() {
    run_db_test(|store, app| async move {
        let pool = store.pool();
        let author = create_account(pool, "viewer-reaction-pages").await;
        let viewer = create_account(pool, "viewer-reaction-page-viewer").await;
        let other = create_account(pool, "viewer-reaction-page-other").await;
        follow(pool, &viewer, &author).await;
        let status = create_status(pool, &author, "page reaction", "public", &[], &[]).await;
        let viewer_token = create_token(pool, &viewer, &["read", "write"]).await;
        let other_token = create_token(pool, &other, &["read", "write"]).await;

        set_reaction(&app, &viewer_token, &status, ":blob:").await;
        set_reaction(&app, &other_token, &status, "⭐").await;

        let page = profile_page(&app, Some(&viewer_token), &author).await;
        let item = status_in(&page["statuses"], &status);
        assert_eq!(
            item["viewer_reaction"], ":blob@social.test:",
            "the page returns the canonical stored key: {item}"
        );

        let page = profile_page(&app, Some(&other_token), &author).await;
        assert_eq!(
            status_in(&page["statuses"], &status)["viewer_reaction"],
            "⭐"
        );

        let page = profile_page(&app, None, &author).await;
        assert!(
            status_in(&page["statuses"], &status)
                .get("viewer_reaction")
                .is_none(),
            "a signed-out profile page omits the field"
        );

        let (code, body) = send(&app, &viewer_token, "GET", "/api/v1/timelines/public", None).await;
        let timeline = json_of(&expect_ok(code, &body, "public timeline"));
        assert_eq!(
            status_in(&timeline, &status)["viewer_reaction"],
            ":blob@social.test:"
        );

        let (code, body) = send(&app, &viewer_token, "GET", "/api/v1/timelines/home", None).await;
        let timeline = json_of(&expect_ok(code, &body, "home timeline"));
        assert_eq!(
            status_in(&timeline, &status)["viewer_reaction"],
            ":blob@social.test:"
        );

        let (code, body) = send_anon(&app, "GET", "/api/v1/timelines/public").await;
        let timeline = json_of(&expect_ok(code, &body, "signed-out public timeline"));
        assert!(status_in(&timeline, &status)
            .get("viewer_reaction")
            .is_none());
    })
    .await;
}

#[tokio::test]
async fn page_hydration_covers_quotes_boost_originals_and_thread_rows() {
    run_db_test(|store, app| async move {
        let pool = store.pool();
        let author = create_account(pool, "viewer-reaction-thread").await;
        let booster = create_account(pool, "viewer-reaction-boost").await;
        let viewer = create_account(pool, "viewer-reaction-thread-viewer").await;
        let target = create_status(pool, &author, "quoted target", "public", &[], &[]).await;
        let source = create_status(pool, &author, "quoted source", "public", &[], &[]).await;
        let reply = create_status(pool, &author, "thread reply", "public", &[], &[]).await;
        quotes::save(
            pool,
            &source,
            Some(&target),
            "https://remote.test/notes/target",
        )
        .await
        .expect("store quote");
        link_reply(pool, &reply, &source, &author).await;
        let viewer_token = create_token(pool, &viewer, &["read", "write"]).await;
        let boost = statuses::reblog(pool, &booster, &source)
            .await
            .expect("boost")
            .expect("boost row");

        set_reaction(&app, &viewer_token, &target, "🎯").await;
        set_reaction(&app, &viewer_token, &source, "📝").await;
        set_reaction(&app, &viewer_token, &reply, "🔥").await;
        set_reaction(&app, &viewer_token, &boost.id, "🚀").await;

        let (code, body) = send(&app, &viewer_token, "GET", "/api/v1/timelines/public", None).await;
        let timeline = json_of(&expect_ok(code, &body, "public timeline"));
        let source_item = status_in(&timeline, &source);
        assert_eq!(source_item["viewer_reaction"], "📝");
        assert_eq!(
            source_item["quote"]["viewer_reaction"], "🎯",
            "the quoted status carries the viewer's reaction to it"
        );
        let boost_item = status_in(&timeline, &boost.id);
        assert_eq!(
            boost_item["viewer_reaction"], "🚀",
            "the boost wrapper carries the viewer's reaction to the wrapper"
        );
        assert_eq!(
            boost_item["reblog"]["viewer_reaction"], "📝",
            "the boost's original carries the viewer's reaction to the original"
        );

        let (code, body) = send(
            &app,
            &viewer_token,
            "GET",
            &format!("/api/v1/pages/status/{source}"),
            None,
        )
        .await;
        let page = json_of(&expect_ok(code, &body, "status page"));
        assert_eq!(page["status"]["viewer_reaction"], "📝");
        assert_eq!(page["status"]["quote"]["viewer_reaction"], "🎯");
        assert_eq!(
            page["descendants"][0]["viewer_reaction"], "🔥",
            "a thread row carries the viewer's reaction"
        );
    })
    .await;
}

async fn link_reply(pool: &PgPool, reply: &str, parent: &str, parent_author: &str) {
    sqlx::query("UPDATE status SET in_reply_to_id = $2, in_reply_to_account_id = $3 WHERE id = $1")
        .bind(reply)
        .bind(parent)
        .bind(parent_author)
        .execute(pool)
        .await
        .expect("link reply");
}
