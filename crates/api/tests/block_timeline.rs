//! Blocking a target clears its posts and boosts of its posts from the blocker's home
//! timeline, and the viewer-scoped public/list reads hide the same rows while anonymous
//! public reads remain unchanged.

mod support;

use std::sync::Arc;

use axum::http::StatusCode;
use axum::Router;

use nodus_server_api::home::{HomeCache, HomeShards, MemoryHomeCache};
use nodus_server_api::{root_router, AppState};
use nodus_server_store::lists;
use nodus_server_store::statuses;
use nodus_server_store::Store;

use support::{
    create_account, create_status, create_token, expect_ok, follow, json_of, run_db_test,
    run_home_db_test, send, send_anon,
};

fn memory_caches() -> Vec<Arc<dyn HomeCache>> {
    vec![Arc::new(MemoryHomeCache::new())]
}

fn valkey_caches() -> Option<Vec<Arc<dyn HomeCache>>> {
    let url = std::env::var("NODUS_TEST_VALKEY_URL")
        .ok()
        .filter(|url| !url.trim().is_empty())?;
    let cache = nodus_server_api::home::ValkeyHomeCache::open(&url)
        .unwrap_or_else(|error| panic!("NODUS_TEST_VALKEY_URL {url} is unusable: {error}"));
    Some(vec![Arc::new(cache)])
}

fn skip(case: &str) {
    eprintln!("skipping the valkey half of {case}: NODUS_TEST_VALKEY_URL is unset");
}

fn app(state: &AppState, home: &Arc<HomeShards>) -> Router {
    root_router(state.clone().with_home(Some(home.clone())))
}

fn ids_of(body: &str) -> Vec<String> {
    json_of(body)
        .as_array()
        .expect("timeline is an array")
        .iter()
        .map(|item| item["id"].as_str().expect("status has an id").to_owned())
        .collect()
}

fn sorted(mut ids: Vec<String>) -> Vec<String> {
    ids.sort();
    ids
}

async fn home_ids(app: &Router, token: &str) -> Vec<String> {
    let (status, body) = send(app, token, "GET", "/api/v1/timelines/home", None).await;
    let body = expect_ok(status, &body, "/api/v1/timelines/home");
    ids_of(&body)
}

async fn post(app: &Router, token: &str, text: &str) -> String {
    let (status, body) = send(
        app,
        token,
        "POST",
        "/api/v1/statuses",
        Some(serde_json::json!({ "status": text, "visibility": "public" })),
    )
    .await;
    let body = expect_ok(status, &body, "POST /api/v1/statuses");
    json_of(&body)["id"].as_str().expect("id").to_owned()
}

async fn public_ids(app: &Router, token: Option<&str>, local: bool) -> Vec<String> {
    let uri = format!("/api/v1/timelines/public?local={local}");
    let (status, body) = match token {
        Some(token) => send(app, token, "GET", &uri, None).await,
        None => send_anon(app, "GET", &uri).await,
    };
    let body = expect_ok(status, &body, &uri);
    ids_of(&body)
}

async fn list_ids(app: &Router, token: &str, list_id: &str) -> Vec<String> {
    let uri = format!("/api/v1/timelines/list/{list_id}");
    let (status, body) = send(app, token, "GET", &uri, None).await;
    let body = expect_ok(status, &body, &uri);
    ids_of(&body)
}

#[tokio::test]
async fn block_clears_the_blockers_home_cache_and_timeline_entries() {
    run_home_db_test(memory_caches(), |store, state, home| async move {
        block_clears_home_with(&store, &state, &home).await;
    })
    .await;
    match valkey_caches() {
        Some(caches) => {
            run_home_db_test(caches, |store, state, home| async move {
                block_clears_home_with(&store, &state, &home).await;
            })
            .await;
        }
        None => skip("block_clears_the_blockers_home_cache_and_timeline_entries"),
    }
}

async fn block_clears_home_with(store: &Store, state: &AppState, home: &Arc<HomeShards>) {
    let pool = store.pool();
    let target = create_account(pool, "blocked_target").await;
    let booster = create_account(pool, "booster").await;
    let reader = create_account(pool, "blocker").await;
    follow(pool, &reader, &target).await;
    follow(pool, &reader, &booster).await;
    let target_token = create_token(pool, &target, &["read", "write:statuses"]).await;
    let booster_token = create_token(pool, &booster, &["read", "write:statuses"]).await;
    let reader_token = create_token(pool, &reader, &["read", "write:blocks"]).await;
    let app = app(state, home);

    let target_post = post(&app, &target_token, "target post").await;
    let booster_post = post(&app, &booster_token, "booster post").await;
    let (status, body) = send(
        &app,
        &booster_token,
        "POST",
        &format!("/api/v1/statuses/{target_post}/reblog"),
        None,
    )
    .await;
    let boost = json_of(&expect_ok(status, &body, "POST …/reblog"));
    let boost_id = boost["id"].as_str().expect("boost id").to_owned();

    let before = home
        .shard(&reader)
        .range(&reader, home.cap())
        .await
        .expect("range");
    for id in [&target_post, &booster_post, &boost_id] {
        assert!(
            before.contains(id),
            "the follow fanned out {id} before the block: {before:?}"
        );
    }

    let (status, body) = send(
        &app,
        &reader_token,
        "POST",
        &format!("/api/v1/accounts/{target}/block"),
        None,
    )
    .await;
    expect_ok(status, &body, "POST /api/v1/accounts/{id}/block");

    let cached = home
        .shard(&reader)
        .range(&reader, home.cap())
        .await
        .expect("range");
    assert!(
        !cached.contains(&target_post) && !cached.contains(&boost_id),
        "the cached timeline still holds a blocked post or boost: {cached:?}"
    );
    assert!(
        cached.contains(&booster_post),
        "the purge removed a followed account's own post: {cached:?}"
    );

    let rows_for_blocked: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM timeline_entry \
          WHERE account_id = $1 AND status_id = ANY($2)",
    )
    .bind(&reader)
    .bind(vec![target_post.clone(), boost_id.clone()])
    .fetch_one(pool)
    .await
    .expect("count timeline entries");
    assert_eq!(
        rows_for_blocked, 0,
        "the materialised rows for the blocked target and its boost survived"
    );
    let rows_for_kept: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM timeline_entry WHERE account_id = $1 AND status_id = $2",
    )
    .bind(&reader)
    .bind(&booster_post)
    .fetch_one(pool)
    .await
    .expect("count kept entry");
    assert_eq!(rows_for_kept, 1);

    for attempt in ["first", "second"] {
        let page = home_ids(&app, &reader_token).await;
        assert_eq!(
            page,
            vec![booster_post.clone()],
            "the {attempt} home read after block is wrong: {page:?}"
        );
    }
}

#[tokio::test]
async fn block_hides_public_and_list_rows_only_for_the_authenticated_viewer() {
    run_db_test(|store, app| async move {
        let pool = store.pool();
        let target = create_account(pool, "public_target").await;
        let booster = create_account(pool, "public_booster").await;
        let reader = create_account(pool, "public_reader").await;
        let token = create_token(pool, &reader, &["read", "write:blocks"]).await;
        let list = lists::create(pool, &reader, "Following", "list", false)
            .await
            .expect("create list");
        lists::add_account(pool, &list.id, &target)
            .await
            .expect("add target");
        lists::add_account(pool, &list.id, &booster)
            .await
            .expect("add booster");

        let target_post = create_status(pool, &target, "target post", "public", &[], &[]).await;
        let booster_post = create_status(pool, &booster, "booster post", "public", &[], &[]).await;
        let boost_id = statuses::reblog_status(pool, &booster, &target_post)
            .await
            .expect("reblog")
            .expect("boostable")
            .0
            .id;
        let all = sorted(vec![
            target_post.clone(),
            booster_post.clone(),
            boost_id.clone(),
        ]);

        for local in [true, false] {
            assert_eq!(
                sorted(public_ids(&app, Some(&token), local).await),
                all,
                "authenticated public timeline before block (local={local})"
            );
            assert_eq!(
                sorted(public_ids(&app, None, local).await),
                all,
                "anonymous public timeline before block (local={local})"
            );
        }
        assert_eq!(sorted(list_ids(&app, &token, &list.id).await), all);

        let (status, body) = send(
            &app,
            &token,
            "POST",
            &format!("/api/v1/accounts/{target}/block"),
            None,
        )
        .await;
        expect_ok(status, &body, "POST …/block");

        for local in [true, false] {
            assert_eq!(
                public_ids(&app, Some(&token), local).await,
                vec![booster_post.clone()],
                "authenticated public timeline hides the blocked target and boost (local={local})"
            );
            assert_eq!(
                sorted(public_ids(&app, None, local).await),
                all,
                "anonymous public timeline must stay unchanged (local={local})"
            );
        }
        assert_eq!(
            list_ids(&app, &token, &list.id).await,
            vec![booster_post.clone()],
            "list timeline hides the blocked target and boost"
        );

        let (status, body) = send(
            &app,
            &token,
            "POST",
            &format!("/api/v1/accounts/{target}/unblock"),
            None,
        )
        .await;
        expect_ok(status, &body, "POST …/unblock");
        assert_eq!(
            sorted(list_ids(&app, &token, &list.id).await),
            all,
            "unblock restores the list rows"
        );
        for local in [true, false] {
            assert_eq!(
                sorted(public_ids(&app, Some(&token), local).await),
                all,
                "unblock restores the public rows (local={local})"
            );
        }
    })
    .await;
}

#[tokio::test]
async fn blocked_author_and_boost_are_not_directly_viewable_or_rebloggable() {
    run_db_test(|store, app| async move {
        let pool = store.pool();
        let target = create_account(pool, "direct_target").await;
        let booster = create_account(pool, "direct_booster").await;
        let reader = create_account(pool, "direct_reader").await;
        let token = create_token(pool, &reader, &["read", "write:blocks", "write:statuses"]).await;
        let target_post = create_status(pool, &target, "target post", "public", &[], &[]).await;
        let booster_post = create_status(pool, &booster, "booster post", "public", &[], &[]).await;
        let boost_id = statuses::reblog_status(pool, &booster, &target_post)
            .await
            .expect("reblog")
            .expect("boostable")
            .0
            .id;
        let target_uri = format!("/api/v1/statuses/{target_post}");
        let boost_uri = format!("/api/v1/statuses/{boost_id}");
        let booster_uri = format!("/api/v1/statuses/{booster_post}");

        let (code, body) = send(&app, &token, "GET", &target_uri, None).await;
        expect_ok(code, &body, "GET direct target before block");
        let (code, body) = send(&app, &token, "GET", &boost_uri, None).await;
        expect_ok(code, &body, "GET boost before block");

        let (code, body) = send(
            &app,
            &token,
            "POST",
            &format!("/api/v1/accounts/{target}/block"),
            None,
        )
        .await;
        expect_ok(code, &body, "POST …/block");

        for (uri, label) in [(&target_uri, "target"), (&boost_uri, "boost")] {
            let (code, body) = send(&app, &token, "GET", uri, None).await;
            assert_eq!(
                code,
                StatusCode::NOT_FOUND,
                "{label} direct GET after block: {body}"
            );
        }
        let (code, body) = send(&app, &token, "GET", &booster_uri, None).await;
        expect_ok(code, &body, "GET booster post after block");

        let (code, body) = send_anon(&app, "GET", &target_uri).await;
        expect_ok(code, &body, "anonymous GET target");
        let (code, body) = send_anon(&app, "GET", &boost_uri).await;
        expect_ok(code, &body, "anonymous GET boost");

        let (code, body) = send(
            &app,
            &token,
            "POST",
            &format!("/api/v1/statuses/{target_post}/reblog"),
            None,
        )
        .await;
        assert_eq!(
            code,
            StatusCode::NOT_FOUND,
            "reblog of a blocked target must be refused: {body}"
        );

        let (code, body) = send(
            &app,
            &token,
            "POST",
            &format!("/api/v1/accounts/{target}/unblock"),
            None,
        )
        .await;
        expect_ok(code, &body, "POST …/unblock");
        let (code, body) = send(&app, &token, "GET", &target_uri, None).await;
        expect_ok(code, &body, "GET target after unblock");
        let (code, body) = send(&app, &token, "GET", &boost_uri, None).await;
        expect_ok(code, &body, "GET boost after unblock");
    })
    .await;
}
