//! The runtime registration policy: administrator writes, public documents, and enforcement.

mod support;

use axum::http::StatusCode;
use serde_json::{json, Value};
use sqlx::PgPool;

use nodus_server_api::{root_router, AppState};
use nodus_server_store::accounts;

use support::{
    create_account, create_token, instance_config, json_of, run_db_test, run_shared_db_test, send,
    send_anon,
};

async fn staff(pool: &PgPool, label: &str, role: &str) -> (String, String) {
    let id = create_account(pool, label).await;
    accounts::set_staff_role(pool, &id, role)
        .await
        .expect("set staff role");
    let token = create_token(pool, &id, &["admin:read", "admin:write"]).await;
    (id, token)
}

fn policy_form(
    registrations_open: bool,
    approval_required: bool,
    require_email_confirmation: bool,
    invites_enabled: bool,
) -> Value {
    json!({
        "registrations_open": registrations_open,
        "approval_required": approval_required,
        "require_email_confirmation": require_email_confirmation,
        "invites_enabled": invites_enabled,
    })
}

async fn set_confirmation_policy(pool: &PgPool, require: bool) {
    sqlx::query(
        "INSERT INTO registration_policy \
             (id, registrations_open, approval_required, require_email_confirmation, invites_enabled) \
         VALUES (true, true, false, $1, true) \
         ON CONFLICT (id) DO UPDATE SET \
             require_email_confirmation = EXCLUDED.require_email_confirmation, \
             updated_at = now()",
    )
    .bind(require)
    .execute(pool)
    .await
    .expect("set confirmation policy");
}

#[tokio::test(flavor = "multi_thread")]
async fn administrators_manage_the_registration_policy_and_writes_are_audited() {
    run_db_test(|store, app| async move {
        let pool = store.pool();
        let (admin_id, admin_token) = staff(pool, "policy-admin", "admin").await;
        let (_, moderator_token) = staff(pool, "policy-mod", "moderator").await;
        let plain = create_account(pool, "policy-plain").await;
        let plain_token = create_token(pool, &plain, &["read", "write"]).await;

        let (status, _) = send(
            &app,
            &plain_token,
            "GET",
            "/api/v1/admin/registration-policy",
            None,
        )
        .await;
        assert_eq!(status, StatusCode::FORBIDDEN);
        let (status, _) = send(
            &app,
            &moderator_token,
            "GET",
            "/api/v1/admin/registration-policy",
            None,
        )
        .await;
        assert_eq!(status, StatusCode::FORBIDDEN);

        let (status, body) = send(
            &app,
            &admin_token,
            "GET",
            "/api/v1/admin/registration-policy",
            None,
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{body}");
        let initial = json_of(&body);
        assert_eq!(initial["registrations_open"], json!(false));
        assert_eq!(initial["approval_required"], json!(false));
        assert_eq!(initial["require_email_confirmation"], json!(false));
        assert_eq!(initial["invites_enabled"], json!(true));
        assert!(initial["updated_at"].is_string(), "{body}");
        assert!(initial["updated_by"].is_null(), "{body}");

        let (status, _) = send(
            &app,
            &moderator_token,
            "PUT",
            "/api/v1/admin/registration-policy",
            Some(policy_form(true, false, false, true)),
        )
        .await;
        assert_eq!(status, StatusCode::FORBIDDEN);

        let (status, body) = send(
            &app,
            &admin_token,
            "PUT",
            "/api/v1/admin/registration-policy",
            Some(policy_form(true, false, true, true)),
        )
        .await;
        assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{body}");
        assert!(body.contains("require_email_confirmation"), "{body}");

        let (status, body) = send(
            &app,
            &admin_token,
            "PUT",
            "/api/v1/admin/registration-policy",
            Some(policy_form(true, true, false, false)),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{body}");
        let saved = json_of(&body);
        assert_eq!(saved["registrations_open"], json!(true));
        assert_eq!(saved["approval_required"], json!(true));
        assert_eq!(saved["require_email_confirmation"], json!(false));
        assert_eq!(saved["invites_enabled"], json!(false));
        assert_eq!(saved["updated_by"], json!(admin_id));
        assert!(saved["updated_at"].is_string(), "{body}");

        let (status, body) = send(
            &app,
            &admin_token,
            "GET",
            "/api/v1/admin/registration-policy",
            None,
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{body}");
        let loaded = json_of(&body);
        assert_eq!(loaded["registrations_open"], json!(true));
        assert_eq!(loaded["approval_required"], json!(true));
        assert_eq!(loaded["invites_enabled"], json!(false));
        assert_eq!(loaded["updated_by"], json!(admin_id));

        let audits: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM audit_log \
             WHERE action = 'registration_policy_updated' \
               AND target_type = 'registration_policy' \
               AND actor_id = $1",
        )
        .bind(&admin_id)
        .fetch_one(pool)
        .await
        .expect("audit count");
        assert_eq!(audits, 1);
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn nodeinfo_and_instance_documents_follow_the_stored_policy() {
    run_db_test(|store, app| async move {
        let pool = store.pool();
        let (_, admin_token) = staff(pool, "policy-docs-admin", "admin").await;

        let (status, body) = send_anon(&app, "GET", "/nodeinfo/2.0").await;
        assert_eq!(status, StatusCode::OK, "{body}");
        assert_eq!(json_of(&body)["openRegistrations"], json!(false));

        let (status, body) = send_anon(&app, "GET", "/api/v1/instance").await;
        assert_eq!(status, StatusCode::OK, "{body}");
        let instance = json_of(&body);
        assert_eq!(instance["registrations"], json!(false));
        assert_eq!(instance["approval_required"], json!(false));
        assert_eq!(instance["invites_enabled"], json!(true));

        let (status, body) = send_anon(&app, "GET", "/api/v2/instance").await;
        assert_eq!(status, StatusCode::OK, "{body}");
        let instance_v2 = json_of(&body);
        assert_eq!(instance_v2["registrations"]["enabled"], json!(false));
        assert_eq!(
            instance_v2["registrations"]["approval_required"],
            json!(false)
        );

        let (status, body) = send(
            &app,
            &admin_token,
            "PUT",
            "/api/v1/admin/registration-policy",
            Some(policy_form(true, true, false, false)),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{body}");

        let (_, body) = send_anon(&app, "GET", "/nodeinfo/2.0").await;
        assert_eq!(json_of(&body)["openRegistrations"], json!(true));
        let (_, body) = send_anon(&app, "GET", "/api/v1/instance").await;
        let instance = json_of(&body);
        assert_eq!(instance["registrations"], json!(true));
        assert_eq!(instance["approval_required"], json!(true));
        assert_eq!(instance["invites_enabled"], json!(false));
        let (_, body) = send_anon(&app, "GET", "/api/v2/instance").await;
        let instance_v2 = json_of(&body);
        assert_eq!(instance_v2["registrations"]["enabled"], json!(true));
        assert_eq!(
            instance_v2["registrations"]["approval_required"],
            json!(true)
        );

        let (status, body) = send(
            &app,
            &admin_token,
            "PUT",
            "/api/v1/admin/registration-policy",
            Some(policy_form(false, false, false, true)),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{body}");
        let (_, body) = send_anon(&app, "GET", "/nodeinfo/2.0").await;
        assert_eq!(json_of(&body)["openRegistrations"], json!(false));
        let (_, body) = send_anon(&app, "GET", "/api/v1/instance").await;
        let instance = json_of(&body);
        assert_eq!(instance["registrations"], json!(false));
        assert_eq!(instance["approval_required"], json!(false));
        assert_eq!(instance["invites_enabled"], json!(true));
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn confirmation_can_be_enabled_only_when_mail_is_configured() {
    run_shared_db_test(|store| async move {
        let pool = store.pool();
        let (_, admin_token) = staff(pool, "policy-mail-admin", "admin").await;
        let app =
            root_router(AppState::new(store.clone(), instance_config()).with_mail_configured(true));

        let (status, body) = send(
            &app,
            &admin_token,
            "PUT",
            "/api/v1/admin/registration-policy",
            Some(policy_form(false, false, true, true)),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{body}");
        let saved = json_of(&body);
        assert_eq!(saved["require_email_confirmation"], json!(true));

        let (status, body) = send(
            &app,
            &admin_token,
            "GET",
            "/api/v1/admin/registration-policy",
            None,
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{body}");
        assert_eq!(json_of(&body)["require_email_confirmation"], json!(true));
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn the_stored_policy_controls_posting_and_following_confirmation() {
    run_shared_db_test(|store| async move {
        let pool = store.pool();
        let app = root_router(AppState::new(store.clone(), instance_config()));
        let account = create_account(pool, "policy-unconfirmed").await;
        sqlx::query(
            "INSERT INTO account_credential (account_id, email, password_hash, confirmed_at) \
             VALUES ($1, $2, 'not-a-real-hash', NULL)",
        )
        .bind(&account)
        .bind(format!("{account}@social.test"))
        .execute(pool)
        .await
        .expect("insert unconfirmed credential");
        let token = create_token(pool, &account, &["write:statuses", "write:follows"]).await;
        let target = create_account(pool, "policy-target").await;

        let (status, body) = send(
            &app,
            &token,
            "POST",
            "/api/v1/statuses",
            Some(json!({"status": "hello"})),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{body}");

        set_confirmation_policy(pool, true).await;
        let (status, body) = send(
            &app,
            &token,
            "POST",
            "/api/v1/statuses",
            Some(json!({"status": "hello again"})),
        )
        .await;
        assert_eq!(status, StatusCode::FORBIDDEN, "{body}");
        assert!(body.to_lowercase().contains("confirm"), "{body}");
        let (status, body) = send(
            &app,
            &token,
            "POST",
            &format!("/api/v1/accounts/{target}/follow"),
            None,
        )
        .await;
        assert_eq!(status, StatusCode::FORBIDDEN, "{body}");

        set_confirmation_policy(pool, false).await;
        let (status, body) = send(
            &app,
            &token,
            "POST",
            &format!("/api/v1/accounts/{target}/follow"),
            None,
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{body}");
    })
    .await;
}
