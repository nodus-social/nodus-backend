//! Password reset against a real Postgres.
//!
//! The request endpoint is tested by comparing whole response bodies, not just statuses:
//! a difference of one sentence is the enumeration oracle the endpoint exists to avoid.

use axum::body::Body;
use axum::http::{header, Request, StatusCode};
use tower::ServiceExt;

#[path = "support/password_reset.rs"]
mod fixtures;
mod support;

use fixtures::{
    activate_two_factor, app, create_account, create_session, csrf, issue_oauth_token, post_form,
    post_form_full, post_form_with_cookies, queued_token, request_reset, response_cookie,
};
use support::run_db_test;

#[tokio::test]
async fn unknown_address_answers_with_the_same_bytes() {
    run_db_test(|pool| async move {
        let app = app(&pool);
        create_account(&pool, "ada", "ada@example.test", "correct horse").await;
        let known = request_reset(&app, "ada@example.test").await;
        let unknown = request_reset(&app, "nobody@example.test").await;
        assert_eq!(known.0, StatusCode::OK);
        assert_eq!(known, unknown, "the answer must not reveal the lookup");
        let queued: i64 = sqlx::query_scalar("SELECT count(*) FROM email_outbox")
            .fetch_one(&pool)
            .await
            .expect("count outbox");
        assert_eq!(queued, 1);
        let links: i64 = sqlx::query_scalar("SELECT count(*) FROM password_reset")
            .fetch_one(&pool)
            .await
            .expect("count reset links");
        assert_eq!(links, 1, "only the existing address gets a link");
    })
    .await;
}

#[tokio::test]
async fn a_token_works_once() {
    run_db_test(|pool| async move {
        let app = app(&pool);
        create_account(&pool, "ada", "ada@example.test", "correct horse").await;
        request_reset(&app, "ada@example.test").await;
        let token = queued_token(&pool).await;
        let before: String = sqlx::query_scalar("SELECT password_hash FROM account_credential")
            .fetch_one(&pool)
            .await
            .expect("read old hash");
        let uri = format!("/auth/password/reset/{token}");
        let (cookie, csrf) = csrf(&app, &uri).await;
        let (status, _) = post_form(
            &app,
            &uri,
            &cookie,
            &[
                ("csrf_token", &csrf),
                ("password", "a new correct horse"),
                ("password_confirmation", "a new correct horse"),
            ],
        )
        .await;
        assert_eq!(status, StatusCode::SEE_OTHER);
        let after: String = sqlx::query_scalar("SELECT password_hash FROM account_credential")
            .fetch_one(&pool)
            .await
            .expect("read new hash");
        assert_ne!(before, after, "the stored password must change");

        let request = Request::builder()
            .uri(&uri)
            .body(Body::empty())
            .expect("build request");
        let response = app.clone().oneshot(request).await.expect("send request");
        assert_eq!(response.status(), StatusCode::GONE);
        let (status, _) = post_form(
            &app,
            &uri,
            &cookie,
            &[
                ("csrf_token", &csrf),
                ("password", "another correct horse"),
                ("password_confirmation", "another correct horse"),
            ],
        )
        .await;
        assert_eq!(status, StatusCode::GONE);
    })
    .await;
}

#[tokio::test]
async fn an_expired_token_is_gone() {
    run_db_test(|pool| async move {
        let app = app(&pool);
        create_account(&pool, "ada", "ada@example.test", "correct horse").await;
        request_reset(&app, "ada@example.test").await;
        let token = queued_token(&pool).await;
        sqlx::query("UPDATE password_reset SET expires_at = now() - interval '1 minute'")
            .execute(&pool)
            .await
            .expect("expire token");
        let uri = format!("/auth/password/reset/{token}");
        let request = Request::builder()
            .uri(&uri)
            .body(Body::empty())
            .expect("build request");
        let response = app.clone().oneshot(request).await.expect("send request");
        assert_eq!(response.status(), StatusCode::GONE);
    })
    .await;
}

#[tokio::test]
async fn a_weak_password_is_refused_by_the_registration_rule_and_keeps_the_token() {
    run_db_test(|pool| async move {
        let app = app(&pool);
        let account_id = create_account(&pool, "ada", "ada@example.test", "correct horse").await;
        request_reset(&app, "ada@example.test").await;
        let token = queued_token(&pool).await;
        let uri = format!("/auth/password/reset/{token}");
        let (cookie, csrf) = csrf(&app, &uri).await;
        let (status, page) = post_form(
            &app,
            &uri,
            &cookie,
            &[
                ("csrf_token", &csrf),
                ("password", "short"),
                ("password_confirmation", "short"),
            ],
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert!(
            String::from_utf8_lossy(&page).contains("at least 8 characters"),
            "registration's sentence should be used verbatim"
        );
        let used: Option<String> =
            sqlx::query_scalar("SELECT used_at::text FROM password_reset WHERE token_hash = $1")
                .bind(nodus_auth::domain::token_hash(&token))
                .fetch_one(&pool)
                .await
                .expect("read token");
        assert!(used.is_none(), "a refused password must not burn the link");

        // The same untouched token still accepts a password the rule allows.
        let (status, _) = post_form(
            &app,
            &uri,
            &cookie,
            &[
                ("csrf_token", &csrf),
                ("password", "a new correct horse"),
                ("password_confirmation", "a new correct horse"),
            ],
        )
        .await;
        assert_eq!(status, StatusCode::SEE_OTHER);
        let _ = account_id;
    })
    .await;
}

#[tokio::test]
async fn a_reset_leaves_only_the_session_it_creates() {
    run_db_test(|pool| async move {
        let app = app(&pool);
        let account_id = create_account(&pool, "ada", "ada@example.test", "correct horse").await;
        create_session(&pool, &account_id, "stolen-session-one").await;
        create_session(&pool, &account_id, "stolen-session-two").await;
        request_reset(&app, "ada@example.test").await;
        let token = queued_token(&pool).await;
        let uri = format!("/auth/password/reset/{token}");
        let (cookie, csrf) = csrf(&app, &uri).await;
        let (status, _, session) = post_form_full(
            &app,
            &uri,
            &cookie,
            &[
                ("csrf_token", &csrf),
                ("password", "a new correct horse"),
                ("password_confirmation", "a new correct horse"),
            ],
        )
        .await;
        assert_eq!(status, StatusCode::SEE_OTHER);

        let rows: Vec<(String, String)> =
            sqlx::query_as("SELECT id, token_hash FROM auth_session WHERE account_id = $1")
                .bind(&account_id)
                .fetch_all(&pool)
                .await
                .expect("read sessions");
        assert_eq!(rows.len(), 1, "the two stolen sessions must be gone");

        let request = Request::builder()
            .uri("/auth/session")
            .header(header::COOKIE, "nodus_auth=stolen-session-one")
            .body(Body::empty())
            .expect("build request");
        let response = app.clone().oneshot(request).await.expect("send request");
        assert_eq!(response.status(), StatusCode::UNAUTHORIZED);

        let session = session.expect("the reset must sign the reader in");
        assert_eq!(
            rows[0].1,
            nodus_auth::domain::token_hash(&session),
            "the surviving row must be the reset's own session"
        );
        let request = Request::builder()
            .uri("/auth/session")
            .header(header::COOKIE, format!("nodus_auth={session}"))
            .body(Body::empty())
            .expect("build request");
        let response = app.clone().oneshot(request).await.expect("send request");
        assert_eq!(response.status(), StatusCode::OK);
    })
    .await;
}

#[tokio::test]
async fn a_reset_on_a_two_factor_account_stops_at_the_challenge() {
    run_db_test(|pool| async move {
        let app = app(&pool);
        let account_id = create_account(&pool, "ada", "ada@example.test", "correct horse").await;
        let (secret, step) = activate_two_factor(&pool, &account_id).await;
        create_session(&pool, &account_id, "stolen-session").await;
        request_reset(&app, "ada@example.test").await;
        let token = queued_token(&pool).await;
        let uri = format!("/auth/password/reset/{token}");
        let (cookie, csrf) = csrf(&app, &uri).await;
        let (status, _, headers) = post_form_with_cookies(
            &app,
            &uri,
            &format!("nodus_csrf={cookie}"),
            &[
                ("csrf_token", &csrf),
                ("password", "a new correct horse"),
                ("password_confirmation", "a new correct horse"),
            ],
        )
        .await;
        assert_eq!(status, StatusCode::SEE_OTHER);
        assert_eq!(
            headers
                .get(header::LOCATION)
                .and_then(|value| value.to_str().ok()),
            Some("/auth/2fa"),
            "the reset must hand the reader to the second-factor page"
        );
        assert!(
            response_cookie(&headers, "nodus_auth").is_none(),
            "the new password alone must not mint a session"
        );
        let challenge = response_cookie(&headers, "nodus_2fa").expect("challenge cookie");
        assert!(
            !challenge.is_empty(),
            "the challenge cookie must not be empty"
        );

        let sessions: i64 =
            sqlx::query_scalar("SELECT count(*) FROM auth_session WHERE account_id = $1")
                .bind(&account_id)
                .fetch_one(&pool)
                .await
                .expect("count sessions");
        assert_eq!(
            sessions, 0,
            "the stolen session is gone and none replaces it before the code"
        );

        let expected_hash = nodus_auth::domain::token_hash(&challenge);
        let stored: Option<String> =
            sqlx::query_scalar("SELECT token_hash FROM auth_2fa_challenge WHERE account_id = $1")
                .bind(&account_id)
                .fetch_optional(&pool)
                .await
                .expect("read challenge");
        assert_eq!(
            stored.as_deref(),
            Some(expected_hash.as_str()),
            "the cookie must name the stored challenge"
        );

        // Answering the challenge with a valid code is what mints the session.
        let nonce = "reset-challenge-nonce";
        let csrf_token = nodus_auth::domain::csrf_token(nonce, None);
        let code = nodus_auth::totp::code_at(&secret, step + 1).expect("code");
        let (status, _, headers) = post_form_with_cookies(
            &app,
            "/auth/2fa",
            &format!("nodus_2fa={challenge}; nodus_csrf={nonce}"),
            &[("code", &code), ("csrf_token", &csrf_token)],
        )
        .await;
        assert_eq!(status, StatusCode::SEE_OTHER);
        let session =
            response_cookie(&headers, "nodus_auth").expect("a valid code issues the session");
        let request = Request::builder()
            .uri("/auth/session")
            .header(header::COOKIE, format!("nodus_auth={session}"))
            .body(Body::empty())
            .expect("build request");
        let response = app.clone().oneshot(request).await.expect("send request");
        assert_eq!(response.status(), StatusCode::OK);
    })
    .await;
}

#[tokio::test]
async fn a_reset_revokes_active_oauth_tokens() {
    run_db_test(|pool| async move {
        let app = app(&pool);
        let account_id = create_account(&pool, "ada", "ada@example.test", "correct horse").await;
        let other_id = create_account(&pool, "grace", "grace@example.test", "correct horse").await;
        issue_oauth_token(&pool, &account_id, "ada-live-token").await;
        issue_oauth_token(&pool, &account_id, "ada-spent-token").await;
        issue_oauth_token(&pool, &other_id, "grace-live-token").await;
        sqlx::query(
            "UPDATE oauth_token SET revoked_at = now() - interval '1 hour' \
             WHERE token_hash = 'ada-spent-token'",
        )
        .execute(&pool)
        .await
        .expect("pre-revoke token");
        let spent_before: Option<String> = sqlx::query_scalar(
            "SELECT revoked_at::text FROM oauth_token WHERE token_hash = 'ada-spent-token'",
        )
        .fetch_one(&pool)
        .await
        .expect("read pre-revoked stamp");

        request_reset(&app, "ada@example.test").await;
        let token = queued_token(&pool).await;
        let uri = format!("/auth/password/reset/{token}");
        let (cookie, csrf) = csrf(&app, &uri).await;
        let (status, _) = post_form(
            &app,
            &uri,
            &cookie,
            &[
                ("csrf_token", &csrf),
                ("password", "a new correct horse"),
                ("password_confirmation", "a new correct horse"),
            ],
        )
        .await;
        assert_eq!(status, StatusCode::SEE_OTHER);

        let revoked: Option<String> = sqlx::query_scalar(
            "SELECT revoked_at::text FROM oauth_token WHERE token_hash = 'ada-live-token'",
        )
        .fetch_one(&pool)
        .await
        .expect("read active token");
        assert!(
            revoked.is_some(),
            "the active token must be revoked by the reset"
        );

        let spent_after: Option<String> = sqlx::query_scalar(
            "SELECT revoked_at::text FROM oauth_token WHERE token_hash = 'ada-spent-token'",
        )
        .fetch_one(&pool)
        .await
        .expect("read pre-revoked stamp");
        assert_eq!(
            spent_after, spent_before,
            "an already revoked token keeps its stamp"
        );

        let other: Option<String> = sqlx::query_scalar(
            "SELECT revoked_at::text FROM oauth_token WHERE token_hash = 'grace-live-token'",
        )
        .fetch_one(&pool)
        .await
        .expect("read other account's token");
        assert!(other.is_none(), "another account's tokens are untouched");
    })
    .await;
}

#[tokio::test]
async fn a_second_request_inside_the_window_is_refused() {
    run_db_test(|pool| async move {
        let app = app(&pool);
        create_account(&pool, "ada", "ada@example.test", "correct horse").await;
        let first = request_reset(&app, "ada@example.test").await;
        assert_eq!(first.0, StatusCode::OK);
        let second = request_reset(&app, "ada@example.test").await;
        assert_eq!(
            second.0,
            StatusCode::TOO_MANY_REQUESTS,
            "{}",
            String::from_utf8_lossy(&second.1)
        );
        assert_ne!(first.1, second.1);
        let queued: i64 = sqlx::query_scalar("SELECT count(*) FROM email_outbox")
            .fetch_one(&pool)
            .await
            .expect("count outbox");
        assert_eq!(queued, 1, "a refused request must not queue mail");
    })
    .await;
}
