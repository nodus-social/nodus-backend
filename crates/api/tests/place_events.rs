//! Place/coordinate metadata, event windows and event attendance on statuses.

mod support;

use axum::http::StatusCode;
use serde_json::{json, Value};

use nodus_server_store::statuses;

use support::{
    create_account, create_status, create_token, expect_ok, follow, json_of, run_db_test, send,
    send_anon,
};

async fn create_event_status(app: &axum::Router, token: &str, text: &str, event: Value) -> Value {
    let (code, body) = send(
        app,
        token,
        "POST",
        "/api/v1/statuses",
        Some(json!({
            "status": text,
            "event": event,
        })),
    )
    .await;
    json_of(&expect_ok(code, &body, "POST /api/v1/statuses"))
}

#[tokio::test]
async fn place_and_event_metadata_round_trip_through_create_show_and_pages() {
    run_db_test(|store, app| async move {
        let pool = store.pool();
        let author = create_account(pool, "place_author").await;
        let token = create_token(pool, &author, &["read", "write:statuses"]).await;

        let (code, body) = send(
            &app,
            &token,
            "POST",
            "/api/v1/statuses",
            Some(json!({
                "status": "Meet at the park",
                "place": {
                    "name": "  People's Park  ",
                    "latitude": 52.5163,
                    "longitude": 13.3777,
                    "url": "https://example.test/park"
                },
                "event": {
                    "start_time": "2026-07-01T18:00:00Z",
                    "end_time": "2026-07-01T20:00:00Z"
                }
            })),
        )
        .await;
        let created = json_of(&expect_ok(code, &body, "POST /api/v1/statuses"));
        let id = created["id"].as_str().expect("status id").to_owned();
        assert_eq!(
            created["place"],
            json!({
                "name": "People's Park",
                "latitude": 52.5163,
                "longitude": 13.3777,
                "url": "https://example.test/park"
            })
        );
        assert_eq!(
            created["event"],
            json!({
                "start_time": "2026-07-01T18:00:00Z",
                "end_time": "2026-07-01T20:00:00Z",
                "will_attend": 0,
                "might_attend": 0,
                "will_not_attend": 0,
                "viewer_attendance": null
            })
        );

        let stored = statuses::by_id(pool, &id)
            .await
            .expect("read status")
            .expect("status exists");
        assert_eq!(
            stored.place.as_ref().map(|place| place.name.as_str()),
            Some("People's Park")
        );
        assert_eq!(
            stored
                .event_start_time
                .map(|time| time.to_rfc3339_opts(chrono::SecondsFormat::Secs, true)),
            Some("2026-07-01T18:00:00Z".to_owned())
        );
        assert_eq!(
            stored
                .event_end_time
                .map(|time| time.to_rfc3339_opts(chrono::SecondsFormat::Secs, true)),
            Some("2026-07-01T20:00:00Z".to_owned())
        );

        let (code, body) = send_anon(&app, "GET", &format!("/api/v1/statuses/{id}")).await;
        let shown = json_of(&expect_ok(code, &body, "GET /api/v1/statuses/{id}"));
        assert_eq!(shown["place"], created["place"]);
        assert_eq!(shown["event"], created["event"]);

        let (code, body) = send(
            &app,
            &token,
            "GET",
            &format!("/api/v1/pages/status/{id}"),
            None,
        )
        .await;
        let page = json_of(&expect_ok(code, &body, "GET /api/v1/pages/status/{id}"));
        assert_eq!(page["status"]["place"], created["place"]);
        assert_eq!(page["status"]["event"], created["event"]);

        let (code, body) = send(&app, &token, "GET", "/api/v1/timelines/home", None).await;
        let timeline = json_of(&expect_ok(code, &body, "GET /api/v1/timelines/home"));
        let on_timeline = timeline
            .as_array()
            .expect("timeline array")
            .iter()
            .find(|item| item["id"] == id)
            .expect("event status on the home timeline");
        assert_eq!(on_timeline["place"], created["place"]);
        assert_eq!(on_timeline["event"], created["event"]);

        // A plain status keeps both nullable objects present and null.
        let plain = create_status(pool, &author, "no place", "public", &[], &[]).await;
        let (code, body) = send(
            &app,
            &token,
            "GET",
            &format!("/api/v1/statuses/{plain}"),
            None,
        )
        .await;
        let plain_dto = json_of(&expect_ok(code, &body, "GET plain status"));
        assert!(plain_dto.get("place").is_some_and(Value::is_null));
        assert!(plain_dto.get("event").is_some_and(Value::is_null));
    })
    .await;
}

#[tokio::test]
async fn place_and_event_validation_rejects_bad_inputs_and_accepts_boundaries() {
    run_db_test(|store, app| async move {
        let pool = store.pool();
        let author = create_account(pool, "validate_author").await;
        let token = create_token(pool, &author, &["read", "write:statuses"]).await;

        let invalid = [
            (
                json!({ "status": "x", "place": { "name": "   " } }),
                "place name",
            ),
            (
                json!({ "status": "x", "place": { "name": "x", "latitude": 90.1 } }),
                "latitude",
            ),
            (
                json!({ "status": "x", "place": { "name": "x", "latitude": -90.1 } }),
                "latitude",
            ),
            (
                json!({ "status": "x", "place": { "name": "x", "longitude": 180.1 } }),
                "longitude",
            ),
            (
                json!({ "status": "x", "place": { "name": "x", "longitude": -180.1 } }),
                "longitude",
            ),
            (
                json!({ "status": "x", "event": { "start_time": "not-a-time" } }),
                "start_time",
            ),
            (json!({ "status": "x", "event": {} }), "start_time"),
            (
                json!({
                    "status": "x",
                    "event": {
                        "start_time": "2026-07-01T18:00:00Z",
                        "end_time": "2026-07-01T17:59:59Z"
                    }
                }),
                "end_time",
            ),
            (
                json!({
                    "status": "x",
                    "event": {
                        "start_time": "2026-07-01T18:00:00Z",
                        "end_time": "bad"
                    }
                }),
                "end_time",
            ),
        ];
        for (body, expected) in invalid {
            let (code, response) =
                send(&app, &token, "POST", "/api/v1/statuses", Some(body.clone())).await;
            assert_eq!(
                code,
                StatusCode::UNPROCESSABLE_ENTITY,
                "body {body} answered: {response}"
            );
            assert!(
                response.contains(expected),
                "body {body} should mention {expected}: {response}"
            );
        }

        let (code, body) = send(
            &app,
            &token,
            "POST",
            "/api/v1/statuses",
            Some(json!({
                "status": "edge coordinates",
                "place": {
                    "name": "  Boundary Point  ",
                    "latitude": 90.0,
                    "longitude": -180.0,
                    "url": "  "
                },
                "event": { "start_time": "2026-07-01T18:00:00+02:00" }
            })),
        )
        .await;
        let created = json_of(&expect_ok(code, &body, "edge coordinates"));
        assert_eq!(created["place"]["name"], "Boundary Point");
        assert_eq!(created["place"]["latitude"], 90.0);
        assert_eq!(created["place"]["longitude"], -180.0);
        assert!(created["place"]["url"].is_null());
        assert_eq!(created["event"]["start_time"], "2026-07-01T16:00:00Z");
        assert!(created["event"]["end_time"].is_null());
    })
    .await;
}

#[tokio::test]
async fn attendance_sets_switches_and_clears_with_counts_and_viewer_state() {
    run_db_test(|store, app| async move {
        let pool = store.pool();
        let author = create_account(pool, "event_author").await;
        let alice = create_account(pool, "attend_alice").await;
        let bob = create_account(pool, "attend_bob").await;
        let author_token = create_token(pool, &author, &["read", "write:statuses"]).await;
        let alice_token = create_token(pool, &alice, &["read", "write:statuses"]).await;
        let bob_token = create_token(pool, &bob, &["read", "write:statuses"]).await;
        let read_only = create_token(pool, &alice, &["read"]).await;
        follow(pool, &bob, &author).await;

        let event = create_event_status(
            &app,
            &author_token,
            "the event",
            json!({ "start_time": "2026-07-01T18:00:00Z" }),
        )
        .await;
        let event_id = event["id"].as_str().expect("event id").to_owned();
        let plain = create_status(pool, &author, "not an event", "public", &[], &[]).await;

        let (code, _) = send_anon(
            &app,
            "POST",
            &format!("/api/v1/statuses/{event_id}/attendance"),
        )
        .await;
        assert_eq!(code, StatusCode::UNAUTHORIZED);

        let (code, body) = send(
            &app,
            &read_only,
            "POST",
            &format!("/api/v1/statuses/{event_id}/attendance"),
            Some(json!({ "attendance": "will_attend" })),
        )
        .await;
        assert_eq!(code, StatusCode::FORBIDDEN, "{body}");
        assert!(body.contains("write:statuses"), "{body}");

        let missing = nodus_server_core::Id::new().to_string();
        let (code, _) = send(
            &app,
            &alice_token,
            "POST",
            &format!("/api/v1/statuses/{missing}/attendance"),
            Some(json!({ "attendance": "will_attend" })),
        )
        .await;
        assert_eq!(code, StatusCode::NOT_FOUND);

        let (code, body) = send(
            &app,
            &alice_token,
            "POST",
            &format!("/api/v1/statuses/{plain}/attendance"),
            Some(json!({ "attendance": "will_attend" })),
        )
        .await;
        assert_eq!(code, StatusCode::UNPROCESSABLE_ENTITY, "{body}");
        assert!(body.contains("no event"), "{body}");

        let (code, body) = send(
            &app,
            &alice_token,
            "POST",
            &format!("/api/v1/statuses/{event_id}/attendance"),
            Some(json!({ "attendance": "maybe" })),
        )
        .await;
        assert_eq!(code, StatusCode::UNPROCESSABLE_ENTITY, "{body}");
        assert!(body.contains("attendance"), "{body}");

        let (code, body) = send(
            &app,
            &alice_token,
            "POST",
            &format!("/api/v1/statuses/{event_id}/attendance"),
            Some(json!({ "attendance": "will_attend" })),
        )
        .await;
        let alice_yes = json_of(&expect_ok(code, &body, "alice will_attend"));
        assert_eq!(
            alice_yes["event"],
            json!({
                "start_time": "2026-07-01T18:00:00Z",
                "end_time": null,
                "will_attend": 1,
                "might_attend": 0,
                "will_not_attend": 0,
                "viewer_attendance": "will_attend"
            })
        );

        // Counts are visible to everyone; viewer_attendance only names the caller's answer.
        let (code, body) = send_anon(&app, "GET", &format!("/api/v1/statuses/{event_id}")).await;
        let anonymous = json_of(&expect_ok(code, &body, "anonymous show"));
        assert_eq!(anonymous["event"]["will_attend"], 1);
        assert!(anonymous["event"]["viewer_attendance"].is_null());
        let (code, body) = send(
            &app,
            &bob_token,
            "GET",
            &format!("/api/v1/statuses/{event_id}"),
            None,
        )
        .await;
        let bob_view = json_of(&expect_ok(code, &body, "bob show"));
        assert_eq!(bob_view["event"]["will_attend"], 1);
        assert!(bob_view["event"]["viewer_attendance"].is_null());

        let (code, body) = send(
            &app,
            &bob_token,
            "POST",
            &format!("/api/v1/statuses/{event_id}/attendance"),
            Some(json!({ "attendance": "might_attend" })),
        )
        .await;
        let bob_maybe = json_of(&expect_ok(code, &body, "bob might_attend"));
        assert_eq!(bob_maybe["event"]["will_attend"], 1);
        assert_eq!(bob_maybe["event"]["might_attend"], 1);
        assert_eq!(bob_maybe["event"]["will_not_attend"], 0);
        assert_eq!(bob_maybe["event"]["viewer_attendance"], "might_attend");

        // Switching replaces the same account's previous answer.
        let (code, body) = send(
            &app,
            &alice_token,
            "POST",
            &format!("/api/v1/statuses/{event_id}/attendance"),
            Some(json!({ "attendance": "might_attend" })),
        )
        .await;
        let switched = json_of(&expect_ok(code, &body, "alice switch"));
        assert_eq!(
            switched["event"],
            json!({
                "start_time": "2026-07-01T18:00:00Z",
                "end_time": null,
                "will_attend": 0,
                "might_attend": 2,
                "will_not_attend": 0,
                "viewer_attendance": "might_attend"
            })
        );

        let (code, body) = send(
            &app,
            &alice_token,
            "POST",
            &format!("/api/v1/statuses/{event_id}/attendance"),
            Some(json!({ "attendance": "will_not_attend" })),
        )
        .await;
        let declined = json_of(&expect_ok(code, &body, "alice no"));
        assert_eq!(
            declined["event"],
            json!({
                "start_time": "2026-07-01T18:00:00Z",
                "end_time": null,
                "will_attend": 0,
                "might_attend": 1,
                "will_not_attend": 1,
                "viewer_attendance": "will_not_attend"
            })
        );

        // Explicit "clear" removes the row.
        let (code, body) = send(
            &app,
            &alice_token,
            "POST",
            &format!("/api/v1/statuses/{event_id}/attendance"),
            Some(json!({ "attendance": "clear" })),
        )
        .await;
        let cleared = json_of(&expect_ok(code, &body, "alice clear"));
        assert_eq!(cleared["event"]["will_not_attend"], 0);
        assert_eq!(cleared["event"]["might_attend"], 1);
        assert!(cleared["event"]["viewer_attendance"].is_null());

        // A null attendance also clears.
        let (code, body) = send(
            &app,
            &bob_token,
            "POST",
            &format!("/api/v1/statuses/{event_id}/attendance"),
            Some(json!({ "attendance": "clear" })),
        )
        .await;
        let _ = json_of(&expect_ok(code, &body, "bob clear"));
        let (code, body) = send(
            &app,
            &bob_token,
            "POST",
            &format!("/api/v1/statuses/{event_id}/attendance"),
            Some(json!({ "attendance": "will_attend" })),
        )
        .await;
        let _ = json_of(&expect_ok(code, &body, "bob set before null clear"));
        let (code, body) = send(
            &app,
            &bob_token,
            "POST",
            &format!("/api/v1/statuses/{event_id}/attendance"),
            Some(json!({ "attendance": null })),
        )
        .await;
        let null_cleared = json_of(&expect_ok(code, &body, "bob null clear"));
        assert_eq!(
            null_cleared["event"],
            json!({
                "start_time": "2026-07-01T18:00:00Z",
                "end_time": null,
                "will_attend": 0,
                "might_attend": 0,
                "will_not_attend": 0,
                "viewer_attendance": null
            })
        );

        // Batch page hydration carries the same tallies and viewer answer.
        let (code, body) = send(
            &app,
            &alice_token,
            "POST",
            &format!("/api/v1/statuses/{event_id}/attendance"),
            Some(json!({ "attendance": "will_attend" })),
        )
        .await;
        let _ = json_of(&expect_ok(code, &body, "alice re-set"));
        let (code, body) = send(
            &app,
            &bob_token,
            "POST",
            &format!("/api/v1/statuses/{event_id}/attendance"),
            Some(json!({ "attendance": "might_attend" })),
        )
        .await;
        let _ = json_of(&expect_ok(code, &body, "bob set for pages"));
        let (code, body) = send(&app, &bob_token, "GET", "/api/v1/timelines/home", None).await;
        let timeline = json_of(&expect_ok(code, &body, "bob home timeline"));
        let on_timeline = timeline
            .as_array()
            .expect("timeline array")
            .iter()
            .find(|item| item["id"] == event_id)
            .expect("event status on bob's home timeline");
        assert_eq!(on_timeline["event"]["will_attend"], 1);
        assert_eq!(on_timeline["event"]["might_attend"], 1);
        assert_eq!(on_timeline["event"]["viewer_attendance"], "might_attend");
    })
    .await;
}
