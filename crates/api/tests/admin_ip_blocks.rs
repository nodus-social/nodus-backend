//! IP blocks from the console: the shape Mastodon clients read, and the scope they need.

use axum::http::StatusCode;
use serde_json::json;

use nodus_server_store::accounts;
use nodus_server_store::ip_block;

mod support;

use support::{create_account, create_token, json_of, run_db_test, send};

async fn staff(pool: &sqlx::PgPool, label: &str, scopes: &[&str]) -> String {
    let id = create_account(pool, label).await;
    accounts::set_staff_role(pool, &id, "admin")
        .await
        .expect("grant role");
    create_token(pool, &id, scopes).await
}

#[tokio::test(flavor = "multi_thread")]
async fn a_block_is_created_listed_edited_and_deleted() {
    run_db_test(|store, app| async move {
        let pool = store.pool();
        let token = staff(pool, "ip-admin", &["admin:read", "admin:write"]).await;

        let (status, body) = send(
            &app,
            &token,
            "POST",
            "/api/v1/admin/ip_blocks",
            Some(json!({
                "ip": "203.0.113.7",
                "severity": "no_access",
                "comment": "scraper",
                "expires_in": "3600",
            })),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "create refused: {body}");
        let created = json_of(&body);
        assert_eq!(created["ip"], json!("203.0.113.0/24"));
        assert_eq!(created["severity"], json!("no_access"));
        assert_eq!(created["comment"], json!("scraper"));
        assert!(created["expires_at"].is_string(), "body: {body}");
        let id = created["id"].as_str().expect("id").to_owned();

        let (status, body) = send(&app, &token, "GET", "/api/v1/admin/ip_blocks", None).await;
        assert_eq!(status, StatusCode::OK, "list refused: {body}");
        assert_eq!(json_of(&body)[0]["id"], json!(id));

        let (status, body) = send(
            &app,
            &token,
            "PUT",
            &format!("/api/v1/admin/ip_blocks/{id}"),
            Some(json!({"severity": "sign_up_block", "comment": "spam signups"})),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "update refused: {body}");
        let updated = json_of(&body);
        assert_eq!(updated["severity"], json!("sign_up_block"));
        assert!(updated["expires_at"].is_null(), "body: {body}");

        let (status, body) = send(
            &app,
            &token,
            "DELETE",
            &format!("/api/v1/admin/ip_blocks/{id}"),
            None,
        )
        .await;
        assert_eq!(status, StatusCode::NO_CONTENT, "delete refused: {body}");
        let (status, body) = send(&app, &token, "GET", "/api/v1/admin/ip_blocks", None).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(json_of(&body), json!([]));
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn an_unknown_severity_and_a_plain_user_are_refused() {
    run_db_test(|store, app| async move {
        let pool = store.pool();
        let token = staff(pool, "ip-admin", &["admin:read", "admin:write"]).await;

        let (status, body) = send(
            &app,
            &token,
            "POST",
            "/api/v1/admin/ip_blocks",
            Some(json!({"ip": "198.51.100.1", "severity": "ban_forever"})),
        )
        .await;
        assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "body: {body}");
        assert!(body.contains("severity"), "body: {body}");

        let plain = create_account(pool, "ip-plain").await;
        let plain_token = create_token(pool, &plain, &["read", "write"]).await;
        let (status, body) = send(&app, &plain_token, "GET", "/api/v1/admin/ip_blocks", None).await;
        assert_eq!(status, StatusCode::FORBIDDEN, "body: {body}");
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_network_whose_block_lapsed_can_be_blocked_again() {
    run_db_test(|store, app| async move {
        let pool = store.pool();
        let token = staff(pool, "ip-admin", &["admin:read", "admin:write"]).await;

        // A block whose row is already past its expiry: the console cannot see it, so it
        // cannot delete it either, and it must not stand in the way of blocking the network
        // again.
        let prefix = ip_block::normalize("198.51.100.9").expect("prefix");
        ip_block::insert(pool, &prefix, ip_block::SIGN_UP_BLOCK, "lapsed", Some(0))
            .await
            .expect("insert lapsed block")
            .expect("a new network has no block yet");
        let (status, body) = send(&app, &token, "GET", "/api/v1/admin/ip_blocks", None).await;
        assert_eq!(status, StatusCode::OK, "list refused: {body}");
        assert_eq!(json_of(&body), json!([]), "a lapsed block is not listed");

        let (status, body) = send(
            &app,
            &token,
            "POST",
            "/api/v1/admin/ip_blocks",
            Some(json!({
                "ip": "198.51.100.9",
                "severity": "no_access",
                "comment": "back again",
                "expires_in": "3600",
            })),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "re-block refused: {body}");
        let created = json_of(&body);
        assert_eq!(created["ip"], json!("198.51.100.0/24"));
        assert_eq!(created["severity"], json!("no_access"));
        assert_eq!(created["comment"], json!("back again"));
        assert!(created["expires_at"].is_string(), "body: {body}");

        let (status, body) = send(&app, &token, "GET", "/api/v1/admin/ip_blocks", None).await;
        assert_eq!(status, StatusCode::OK, "list refused: {body}");
        assert_eq!(json_of(&body)[0]["id"], created["id"]);
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn an_expires_in_that_is_not_positive_and_bounded_is_refused() {
    run_db_test(|store, app| async move {
        let pool = store.pool();
        let token = staff(pool, "ip-admin", &["admin:read", "admin:write"]).await;
        let oversized = i64::MAX.to_string();

        for expires_in in ["0", "-1", oversized.as_str()] {
            let (status, body) = send(
                &app,
                &token,
                "POST",
                "/api/v1/admin/ip_blocks",
                Some(json!({
                    "ip": "203.0.113.20",
                    "severity": "no_access",
                    "expires_in": expires_in,
                })),
            )
            .await;
            assert_eq!(
                status,
                StatusCode::UNPROCESSABLE_ENTITY,
                "create accepted expires_in {expires_in}: {body}"
            );
            assert!(body.contains("expires_in"), "body: {body}");
        }

        // None of those wrote a row, so the address is still free to block at the ceiling of
        // the accepted range; an edit is held to the same bound.
        let (status, body) = send(
            &app,
            &token,
            "POST",
            "/api/v1/admin/ip_blocks",
            Some(json!({
                "ip": "203.0.113.20",
                "severity": "no_access",
                "expires_in": "315360000",
            })),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "create refused: {body}");
        let id = json_of(&body)["id"].as_str().expect("id").to_owned();

        for expires_in in ["0", "-1", oversized.as_str()] {
            let (status, body) = send(
                &app,
                &token,
                "PUT",
                &format!("/api/v1/admin/ip_blocks/{id}"),
                Some(json!({"severity": "sign_up_block", "expires_in": expires_in})),
            )
            .await;
            assert_eq!(
                status,
                StatusCode::UNPROCESSABLE_ENTITY,
                "edit accepted expires_in {expires_in}: {body}"
            );
        }
    })
    .await;
}
