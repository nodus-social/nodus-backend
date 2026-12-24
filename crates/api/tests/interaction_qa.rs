//! End-to-end interaction QA: favourites, bookmarks, boosts and reactions across the
//! Mastodon, Nodus and page surfaces.
//!
//! The client sends both the `DELETE …/{favourite,bookmark,reblog}` spelling and the
//! Mastodon `POST …/{unfavourite,unbookmark,unreblog}` spelling. A viewer's own state must
//! survive every surface that paints a status, and an interaction response must carry the
//! count its own write just produced.

mod support;

use axum::http::StatusCode;
use serde_json::{json, Value};

use nodus_server_store::{social, statuses};

use support::{
    create_account, create_status, create_token, expect_ok, follow, json_of, run_db_test, send,
    send_anon,
};

const READ_WRITE: &[&str] = &["read", "write"];

fn find_status<'a>(items: &'a Value, id: &str) -> &'a Value {
    items
        .as_array()
        .expect("array of statuses")
        .iter()
        .find(|item| item["id"] == id)
        .unwrap_or_else(|| panic!("status {id} absent from {items}"))
}

fn find_boost_of<'a>(items: &'a Value, original: &str) -> &'a Value {
    items
        .as_array()
        .expect("array of statuses")
        .iter()
        .find(|item| item["reblog"]["id"] == original)
        .unwrap_or_else(|| panic!("boost of {original} absent from {items}"))
}

async fn count(pool: &sqlx::PgPool, sql: &str, id: &str) -> i64 {
    sqlx::query_scalar(sql)
        .bind(id)
        .fetch_one(pool)
        .await
        .expect("count rows")
}

#[tokio::test]
async fn favourite_bookmark_boost_round_trip_is_visible_on_every_surface() {
    run_db_test(|store, app| async move {
        let pool = store.pool();
        let author = create_account(pool, "qa-author").await;
        let reader = create_account(pool, "qa-reader").await;
        let token = create_token(pool, &reader, READ_WRITE).await;
        follow(pool, &reader, &author).await;
        let status =
            create_status(pool, &author, "post with #qa tag", "public", &[], &["qa"]).await;

        // ── favourite: response flag, count, persistence and notification ────────
        let (code, body) = send(
            &app,
            &token,
            "POST",
            &format!("/api/v1/statuses/{status}/favourite"),
            None,
        )
        .await;
        let fav = json_of(&expect_ok(code, &body, "POST …/favourite"));
        assert_eq!(fav["favourited"], true, "favourite response flag: {fav}");
        assert_eq!(
            fav["favourites_count"], 1,
            "favourite response must report the count its write produced: {fav}"
        );
        assert_eq!(
            count(
                pool,
                "SELECT count(*) FROM favourite WHERE status_id = $1",
                &status
            )
            .await,
            1
        );
        assert_eq!(
            count(
                pool,
                "SELECT count(*) FROM notification WHERE kind = 'favourite' AND status_id = $1",
                &status
            )
            .await,
            1
        );

        // Repeating the verb is idempotent and does not notify twice.
        let (code, body) = send(
            &app,
            &token,
            "POST",
            &format!("/api/v1/statuses/{status}/favourite"),
            None,
        )
        .await;
        let fav_again = json_of(&expect_ok(code, &body, "second POST …/favourite"));
        assert_eq!(fav_again["favourites_count"], 1, "{fav_again}");
        assert_eq!(
            count(
                pool,
                "SELECT count(*) FROM favourite WHERE status_id = $1",
                &status
            )
            .await,
            1
        );
        assert_eq!(
            count(
                pool,
                "SELECT count(*) FROM notification WHERE kind = 'favourite' AND status_id = $1",
                &status
            )
            .await,
            1,
            "a repeated favourite must not notify twice"
        );

        // ── bookmark: response flag, persistence and duplicate constraint ───────
        let (code, body) = send(
            &app,
            &token,
            "POST",
            &format!("/api/v1/statuses/{status}/bookmark"),
            None,
        )
        .await;
        let mark = json_of(&expect_ok(code, &body, "POST …/bookmark"));
        assert_eq!(mark["bookmarked"], true, "bookmark response flag: {mark}");
        assert_eq!(
            count(
                pool,
                "SELECT count(*) FROM bookmark WHERE status_id = $1",
                &status
            )
            .await,
            1
        );
        let (code, body) = send(
            &app,
            &token,
            "POST",
            &format!("/api/v1/statuses/{status}/bookmark"),
            None,
        )
        .await;
        let mark_again = json_of(&expect_ok(code, &body, "second POST …/bookmark"));
        assert_eq!(mark_again["bookmarked"], true, "{mark_again}");
        assert_eq!(
            count(
                pool,
                "SELECT count(*) FROM bookmark WHERE status_id = $1",
                &status
            )
            .await,
            1,
            "bookmark is unique per account and status"
        );

        // ── reblog: wrapper carries its original, count and notification ────────
        let (code, body) = send(
            &app,
            &token,
            "POST",
            &format!("/api/v1/statuses/{status}/reblog"),
            None,
        )
        .await;
        let boost = json_of(&expect_ok(code, &body, "POST …/reblog"));
        let boost_id = boost["id"].as_str().expect("boost id").to_owned();
        assert_eq!(
            boost["reblog"]["id"], status,
            "reblog response must carry the boosted status: {boost}"
        );
        assert_eq!(
            boost["reblog"]["reblogged"], true,
            "boosted original reports the viewer's boost: {boost}"
        );
        assert_eq!(
            boost["reblog"]["reblogs_count"], 1,
            "boosted original count follows the boost: {boost}"
        );
        assert_eq!(
            count(
                pool,
                "SELECT count(*) FROM status WHERE reblog_of_id = $1 AND deleted_at IS NULL",
                &status
            )
            .await,
            1
        );
        assert_eq!(
            count(
                pool,
                "SELECT count(*) FROM notification WHERE kind = 'reblog' AND status_id = $1",
                &status
            )
            .await,
            1
        );

        let (code, body) = send(
            &app,
            &token,
            "POST",
            &format!("/api/v1/statuses/{status}/reblog"),
            None,
        )
        .await;
        let boost_again = json_of(&expect_ok(code, &body, "second POST …/reblog"));
        assert_eq!(boost_again["id"], boost_id, "reblog is idempotent");
        assert_eq!(
            count(
                pool,
                "SELECT count(*) FROM status WHERE reblog_of_id = $1 AND deleted_at IS NULL",
                &status
            )
            .await,
            1
        );
        assert_eq!(
            count(
                pool,
                "SELECT count(*) FROM notification WHERE kind = 'reblog' AND status_id = $1",
                &status
            )
            .await,
            1,
            "a repeated reblog must not notify twice"
        );

        // ── every reading surface must show the viewer's own state ─────────────
        let (code, body) = send(
            &app,
            &token,
            "GET",
            &format!("/api/v1/statuses/{status}"),
            None,
        )
        .await;
        let single = json_of(&expect_ok(code, &body, "GET …/statuses/{id}"));
        assert_eq!(single["favourited"], true, "{single}");
        assert_eq!(single["bookmarked"], true, "{single}");
        assert_eq!(single["reblogged"], true, "{single}");
        assert_eq!(single["favourites_count"], 1, "{single}");
        assert_eq!(single["reblogs_count"], 1, "{single}");

        let (code, body) = send(&app, &token, "GET", "/api/v1/timelines/public", None).await;
        let public = json_of(&expect_ok(code, &body, "public timeline"));
        let on_public = find_status(&public, &status);
        assert_eq!(
            on_public["favourited"], true,
            "public timeline: {on_public}"
        );
        assert_eq!(
            on_public["bookmarked"], true,
            "public timeline: {on_public}"
        );
        assert_eq!(on_public["reblogged"], true, "public timeline: {on_public}");
        let public_boost = find_boost_of(&public, &status);
        assert_eq!(
            public_boost["reblog"]["favourited"], true,
            "boost original on public timeline: {public_boost}"
        );
        assert_eq!(
            public_boost["reblog"]["bookmarked"], true,
            "boost original on public timeline: {public_boost}"
        );

        let (code, body) = send(&app, &token, "GET", "/api/v1/timelines/home", None).await;
        let home = json_of(&expect_ok(code, &body, "home timeline"));
        let on_home = find_status(&home, &status);
        assert_eq!(on_home["favourited"], true, "home timeline: {on_home}");
        assert_eq!(on_home["bookmarked"], true, "home timeline: {on_home}");
        assert_eq!(on_home["reblogged"], true, "home timeline: {on_home}");

        let (code, body) = send(&app, &token, "GET", "/api/v1/timelines/tag/qa", None).await;
        let tagged = json_of(&expect_ok(code, &body, "tag timeline"));
        let on_tag = find_status(&tagged, &status);
        assert_eq!(on_tag["favourited"], true, "tag timeline: {on_tag}");
        assert_eq!(on_tag["bookmarked"], true, "tag timeline: {on_tag}");

        let (code, body) = send(
            &app,
            &token,
            "GET",
            &format!("/api/v1/accounts/{author}/statuses"),
            None,
        )
        .await;
        let profile = json_of(&expect_ok(code, &body, "account statuses"));
        let on_profile = find_status(&profile, &status);
        assert_eq!(
            on_profile["favourited"], true,
            "account statuses: {on_profile}"
        );
        assert_eq!(
            on_profile["bookmarked"], true,
            "account statuses: {on_profile}"
        );

        let (code, body) = send(
            &app,
            &token,
            "GET",
            &format!("/api/v1/pages/status/{status}"),
            None,
        )
        .await;
        let page = json_of(&expect_ok(code, &body, "status page"));
        assert_eq!(page["status"]["favourited"], true, "status page: {page}");
        assert_eq!(page["status"]["bookmarked"], true, "status page: {page}");
        assert_eq!(page["status"]["reblogged"], true, "status page: {page}");

        let (code, body) = send(&app, &token, "GET", "/api/v1/favourites", None).await;
        let shelf = json_of(&expect_ok(code, &body, "favourites shelf"));
        assert_eq!(find_status(&shelf, &status)["favourited"], true, "{shelf}");
        let (code, body) = send(&app, &token, "GET", "/api/v1/bookmarks", None).await;
        let marks = json_of(&expect_ok(code, &body, "bookmarks shelf"));
        assert_eq!(find_status(&marks, &status)["bookmarked"], true, "{marks}");

        // ── Mastodon's POST un-verbs (what the pinned client sends) ─────────────
        let (code, body) = send(
            &app,
            &token,
            "POST",
            &format!("/api/v1/statuses/{status}/unfavourite"),
            None,
        )
        .await;
        let unfav = json_of(&expect_ok(code, &body, "POST …/unfavourite"));
        assert_eq!(unfav["favourited"], false, "{unfav}");
        assert_eq!(
            unfav["favourites_count"], 0,
            "unfavourite response must report the decremented count: {unfav}"
        );
        assert_eq!(
            count(
                pool,
                "SELECT count(*) FROM favourite WHERE status_id = $1",
                &status
            )
            .await,
            0
        );

        let (code, body) = send(
            &app,
            &token,
            "POST",
            &format!("/api/v1/statuses/{status}/unbookmark"),
            None,
        )
        .await;
        let unmark = json_of(&expect_ok(code, &body, "POST …/unbookmark"));
        assert_eq!(unmark["bookmarked"], false, "{unmark}");
        assert_eq!(
            count(
                pool,
                "SELECT count(*) FROM bookmark WHERE status_id = $1",
                &status
            )
            .await,
            0
        );

        let (code, body) = send(
            &app,
            &token,
            "POST",
            &format!("/api/v1/statuses/{status}/unreblog"),
            None,
        )
        .await;
        let unboost = json_of(&expect_ok(code, &body, "POST …/unreblog"));
        assert_eq!(unboost["reblogged"], false, "{unboost}");
        assert_eq!(unboost["reblogs_count"], 0, "{unboost}");
        assert_eq!(
            count(
                pool,
                "SELECT count(*) FROM status WHERE reblog_of_id = $1 AND deleted_at IS NULL",
                &status
            )
            .await,
            0
        );
        let (code, body) = send(
            &app,
            &token,
            "GET",
            &format!("/api/v1/statuses/{boost_id}"),
            None,
        )
        .await;
        assert_eq!(
            code,
            StatusCode::NOT_FOUND,
            "a withdrawn boost row is gone: {body}"
        );

        // The legacy DELETE spellings still answer 200 and undo the same rows.
        let (code, body) = send(
            &app,
            &token,
            "POST",
            &format!("/api/v1/statuses/{status}/favourite"),
            None,
        )
        .await;
        expect_ok(code, &body, "re-favourite");
        let (code, body) = send(
            &app,
            &token,
            "DELETE",
            &format!("/api/v1/statuses/{status}/favourite"),
            None,
        )
        .await;
        let deleted = json_of(&expect_ok(code, &body, "DELETE …/favourite"));
        assert_eq!(deleted["favourited"], false, "{deleted}");
        assert_eq!(deleted["favourites_count"], 0, "{deleted}");

        let (code, body) = send(
            &app,
            &token,
            "POST",
            &format!("/api/v1/statuses/{status}/bookmark"),
            None,
        )
        .await;
        expect_ok(code, &body, "re-bookmark");
        let (code, body) = send(
            &app,
            &token,
            "DELETE",
            &format!("/api/v1/statuses/{status}/bookmark"),
            None,
        )
        .await;
        let deleted = json_of(&expect_ok(code, &body, "DELETE …/bookmark"));
        assert_eq!(deleted["bookmarked"], false, "{deleted}");

        let (code, body) = send(
            &app,
            &token,
            "POST",
            &format!("/api/v1/statuses/{status}/reblog"),
            None,
        )
        .await;
        expect_ok(code, &body, "re-reblog");
        let (code, body) = send(
            &app,
            &token,
            "DELETE",
            &format!("/api/v1/statuses/{status}/reblog"),
            None,
        )
        .await;
        let deleted = json_of(&expect_ok(code, &body, "DELETE …/reblog"));
        assert_eq!(deleted["reblogged"], false, "{deleted}");
        assert_eq!(deleted["reblogs_count"], 0, "{deleted}");
    })
    .await;
}

#[tokio::test]
async fn interaction_scopes_and_visibility_gates_refuse_the_wrong_caller() {
    run_db_test(|store, app| async move {
        let pool = store.pool();
        let author = create_account(pool, "scope-author").await;
        let reader = create_account(pool, "scope-reader").await;
        let stranger = create_account(pool, "scope-stranger").await;
        follow(pool, &reader, &author).await;

        let local = create_status(pool, &author, "scope target", "public", &[], &[]).await;
        let read_only = create_token(pool, &reader, &["read"]).await;
        let favourite_token = create_token(pool, &reader, &["write:favourites"]).await;
        let bookmark_token = create_token(pool, &reader, &["write:bookmarks"]).await;
        let statuses_token = create_token(pool, &reader, &["write:statuses"]).await;
        let writer = create_token(pool, &reader, READ_WRITE).await;

        // Anonymous interactions are refused before any scope check.
        for verb in ["favourite", "bookmark", "reblog"] {
            let (code, _) =
                send_anon(&app, "POST", &format!("/api/v1/statuses/{local}/{verb}")).await;
            assert_eq!(code, StatusCode::UNAUTHORIZED, "anonymous {verb}");
        }

        // A read-only token cannot write, and the error names the missing scope.
        for (verb, scope) in [
            ("favourite", "write:favourites"),
            ("bookmark", "write:bookmarks"),
            ("reblog", "write:statuses"),
        ] {
            let (code, body) = send(
                &app,
                &read_only,
                "POST",
                &format!("/api/v1/statuses/{local}/{verb}"),
                None,
            )
            .await;
            assert_eq!(code, StatusCode::FORBIDDEN, "{verb}: {body}");
            assert!(
                body.contains(&format!("requires the {scope} scope")),
                "{verb} must name {scope}: {body}"
            );
        }

        // Granular write tokens reach their own verb and nothing beside it.
        let (code, body) = send(
            &app,
            &favourite_token,
            "POST",
            &format!("/api/v1/statuses/{local}/favourite"),
            None,
        )
        .await;
        expect_ok(code, &body, "write:favourites favourite");
        let (code, body) = send(
            &app,
            &favourite_token,
            "POST",
            &format!("/api/v1/statuses/{local}/bookmark"),
            None,
        )
        .await;
        assert_eq!(code, StatusCode::FORBIDDEN, "{body}");
        assert!(body.contains("write:bookmarks"), "{body}");
        let (code, body) = send(
            &app,
            &favourite_token,
            "POST",
            &format!("/api/v1/statuses/{local}/unfavourite"),
            None,
        )
        .await;
        expect_ok(code, &body, "write:favourites unfavourite");

        let (code, body) = send(
            &app,
            &bookmark_token,
            "POST",
            &format!("/api/v1/statuses/{local}/bookmark"),
            None,
        )
        .await;
        expect_ok(code, &body, "write:bookmarks bookmark");
        let (code, body) = send(
            &app,
            &bookmark_token,
            "POST",
            &format!("/api/v1/statuses/{local}/unbookmark"),
            None,
        )
        .await;
        expect_ok(code, &body, "write:bookmarks unbookmark");
        let (code, body) = send(
            &app,
            &bookmark_token,
            "POST",
            &format!("/api/v1/statuses/{local}/favourite"),
            None,
        )
        .await;
        assert_eq!(code, StatusCode::FORBIDDEN, "{body}");
        assert!(body.contains("write:favourites"), "{body}");

        let (code, body) = send(
            &app,
            &statuses_token,
            "POST",
            &format!("/api/v1/statuses/{local}/reblog"),
            None,
        )
        .await;
        expect_ok(code, &body, "write:statuses reblog");
        let (code, body) = send(
            &app,
            &statuses_token,
            "POST",
            &format!("/api/v1/statuses/{local}/unreblog"),
            None,
        )
        .await;
        expect_ok(code, &body, "write:statuses unreblog");

        // Reads need their own family too.
        let (code, body) = send(&app, &bookmark_token, "GET", "/api/v1/bookmarks", None).await;
        assert_eq!(code, StatusCode::FORBIDDEN, "{body}");
        assert!(body.contains("read:bookmarks"), "{body}");
        let (code, body) = send(&app, &read_only, "GET", "/api/v1/favourites", None).await;
        expect_ok(code, &body, "read favourites");

        // Visibility and moderation: invisible statuses answer 404, except a visible
        // private post that simply cannot be boosted (422).
        let private = create_status(pool, &author, "followers only", "private", &[], &[]).await;
        let (code, body) = send(
            &app,
            &writer,
            "POST",
            &format!("/api/v1/statuses/{private}/favourite"),
            None,
        )
        .await;
        expect_ok(code, &body, "follower favourite private");
        let (code, body) = send(
            &app,
            &writer,
            "POST",
            &format!("/api/v1/statuses/{private}/reblog"),
            None,
        )
        .await;
        assert_eq!(code, StatusCode::UNPROCESSABLE_ENTITY, "{body}");

        let stranger_token = create_token(pool, &stranger, READ_WRITE).await;
        for verb in ["favourite", "bookmark", "reblog"] {
            let (code, _) = send(
                &app,
                &stranger_token,
                "POST",
                &format!("/api/v1/statuses/{private}/{verb}"),
                None,
            )
            .await;
            assert_eq!(code, StatusCode::NOT_FOUND, "stranger {verb} private");
        }

        let direct = create_status(
            pool,
            &author,
            "just for reader",
            "direct",
            &[reader.clone()],
            &[],
        )
        .await;
        for verb in ["favourite", "bookmark"] {
            let (code, body) = send(
                &app,
                &writer,
                "POST",
                &format!("/api/v1/statuses/{direct}/{verb}"),
                None,
            )
            .await;
            expect_ok(code, &body, "mentioned participant {verb} direct");
            let (code, _) = send(
                &app,
                &stranger_token,
                "POST",
                &format!("/api/v1/statuses/{direct}/{verb}"),
                None,
            )
            .await;
            assert_eq!(code, StatusCode::NOT_FOUND, "stranger {verb} direct");
        }

        let quarantined = create_status(pool, &author, "removed by mod", "public", &[], &[]).await;
        assert!(statuses::quarantine(pool, &quarantined)
            .await
            .expect("quarantine"));
        let (code, _) = send(
            &app,
            &writer,
            "POST",
            &format!("/api/v1/statuses/{quarantined}/favourite"),
            None,
        )
        .await;
        assert_eq!(code, StatusCode::NOT_FOUND, "quarantined favourite");

        let deleted = create_status(pool, &author, "soon deleted", "public", &[], &[]).await;
        assert!(statuses::delete_owned(pool, &deleted, &author)
            .await
            .expect("delete"));
        let (code, _) = send(
            &app,
            &writer,
            "POST",
            &format!("/api/v1/statuses/{deleted}/bookmark"),
            None,
        )
        .await;
        assert_eq!(code, StatusCode::NOT_FOUND, "deleted bookmark");

        // The author's own favourite does not create a self-notification.
        let author_token = create_token(pool, &author, READ_WRITE).await;
        let interpreted = create_status(pool, &author, "self fav", "public", &[], &[]).await;
        let (code, body) = send(
            &app,
            &author_token,
            "POST",
            &format!("/api/v1/statuses/{interpreted}/favourite"),
            None,
        )
        .await;
        expect_ok(code, &body, "self favourite");
        assert_eq!(
            social::notifications(pool, &author, None, 20, &[], Some(false))
                .await
                .expect("notifications")
                .iter()
                .filter(
                    |row| row.kind == "favourite" && row.status_id.as_deref() == Some(&interpreted)
                )
                .count(),
            0,
            "self-favourite must not notify the author"
        );
    })
    .await;
}

#[tokio::test]
async fn nodus_batch_and_rate_limited_reads_keep_the_viewers_state() {
    run_db_test(|store, app| async move {
        let pool = store.pool();
        let author = create_account(pool, "nodus-qa-author").await;
        let reader = create_account(pool, "nodus-qa-reader").await;
        let token = create_token(pool, &reader, READ_WRITE).await;
        let status = create_status(pool, &author, "batch target", "public", &[], &[]).await;

        let mut boost_id = String::new();
        for verb in ["favourite", "bookmark", "reblog"] {
            let (code, body) = send(
                &app,
                &token,
                "POST",
                &format!("/api/v1/statuses/{status}/{verb}"),
                None,
            )
            .await;
            let performed = json_of(&expect_ok(code, &body, verb));
            if verb == "reblog" {
                boost_id = performed["id"].as_str().expect("boost id").to_owned();
            }
        }

        let batch = json!([
            { "id": "s", "method": "status", "params": { "id": status } },
            { "id": "b", "method": "status", "params": { "id": boost_id } },
            {
                "id": "t",
                "method": "timeline",
                "params": { "name": "timeline:federated", "limit": 20 }
            }
        ]);
        let (code, body) = send(&app, &token, "POST", "/api/v1/nodus/batch", Some(batch)).await;
        let response = json_of(&expect_ok(code, &body, "nodus batch"));
        let single = &response["results"][0]["value"];
        assert_eq!(single["favourited"], true, "batch status: {single}");
        assert_eq!(single["bookmarked"], true, "batch status: {single}");
        assert_eq!(single["reblogged"], true, "batch status: {single}");
        assert_eq!(single["favourites_count"], 1, "batch status: {single}");
        let wrapped = &response["results"][1]["value"];
        assert_eq!(wrapped["id"], boost_id, "batch boost wrapper: {wrapped}");
        assert_eq!(
            wrapped["reblog"]["id"], status,
            "batch status boost wrapper carries its original: {wrapped}"
        );
        assert_eq!(
            wrapped["reblog"]["favourited"], true,
            "batch boost original reports the viewer's favourite: {wrapped}"
        );
        assert_eq!(
            wrapped["reblog"]["bookmarked"], true,
            "batch boost original reports the viewer's bookmark: {wrapped}"
        );
        let timeline = &response["results"][2]["value"];
        let on_timeline = find_status(timeline, &status);
        assert_eq!(
            on_timeline["favourited"], true,
            "batch timeline: {on_timeline}"
        );
        assert_eq!(
            on_timeline["bookmarked"], true,
            "batch timeline: {on_timeline}"
        );
        assert_eq!(
            on_timeline["reblogged"], true,
            "batch timeline: {on_timeline}"
        );
        let boost_on_timeline = find_boost_of(timeline, &status);
        assert_eq!(
            boost_on_timeline["reblog"]["favourited"], true,
            "batch timeline boost original: {boost_on_timeline}"
        );

        // `/api/v1/statuses/{id}` is rate-limited: the limiter resolves the token to key
        // the bucket and reuses that identity for the handler. The response still has
        // to be this viewer's state, on both a cold and a cached identity hint.
        for attempt in ["cold", "warm"] {
            let (code, body) = send(
                &app,
                &token,
                "GET",
                &format!("/api/v1/statuses/{status}"),
                None,
            )
            .await;
            let dto = json_of(&expect_ok(code, &body, attempt));
            assert_eq!(dto["favourited"], true, "{attempt}: {dto}");
            assert_eq!(dto["bookmarked"], true, "{attempt}: {dto}");
            assert_eq!(dto["reblogged"], true, "{attempt}: {dto}");
        }

        // A second account reads the same status through the same limiter: its bucket
        // and payload are its own, not the previous viewer's.
        let author_token = create_token(pool, &author, READ_WRITE).await;
        let (code, body) = send(
            &app,
            &author_token,
            "GET",
            &format!("/api/v1/statuses/{status}"),
            None,
        )
        .await;
        let other = json_of(&expect_ok(code, &body, "other viewer"));
        assert_eq!(other["favourited"], false, "{other}");
        assert_eq!(other["bookmarked"], false, "{other}");

        // Revoking the token stops the rate-limited read even though the limiter's bucket
        // hint still names the account for its short window.
        sqlx::query("UPDATE oauth_token SET revoked_at = now() WHERE token_hash = $1")
            .bind(nodus_auth::domain::token_hash(&token))
            .execute(pool)
            .await
            .expect("revoke token");
        let (code, body) = send(
            &app,
            &token,
            "GET",
            &format!("/api/v1/statuses/{status}"),
            None,
        )
        .await;
        assert_eq!(
            code,
            StatusCode::UNAUTHORIZED,
            "a revoked token must not ride the limiter hint: {body}"
        );
    })
    .await;
}
