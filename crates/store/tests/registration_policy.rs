//! The runtime registration policy and invitation validity checks.

use chrono::{Duration, Utc};
use nodus_server_store::accounts::{self, NewAccount};
use nodus_server_store::invites;
use nodus_server_store::registration::{self, RegistrationPolicy};

async fn account(pool: &sqlx::PgPool, label: &str) -> String {
    accounts::insert(
        pool,
        &NewAccount {
            username: &format!("policy_{label}"),
            display_name: label,
            note: "",
            bot: false,
            locked: false,
        },
    )
    .await
    .expect("account")
    .id
}

#[sqlx::test(migrations = "./migrations")]
async fn an_unsaved_policy_falls_back_to_the_configured_defaults(pool: sqlx::PgPool) {
    let policy = registration::load(&pool, true, true)
        .await
        .expect("load fallback");
    assert!(policy.registrations_open);
    assert!(!policy.approval_required);
    assert!(policy.require_email_confirmation);
    assert!(policy.invites_enabled);
    assert!(policy.updated_by.is_none());

    let closed = registration::load(&pool, false, false)
        .await
        .expect("load closed fallback");
    assert!(!closed.registrations_open);
    assert!(!closed.require_email_confirmation);
}

#[sqlx::test(migrations = "./migrations")]
async fn saving_the_policy_upserts_the_singleton_and_records_the_editor(pool: sqlx::PgPool) {
    let admin = account(&pool, "admin").await;
    let policy = RegistrationPolicy {
        registrations_open: true,
        approval_required: true,
        require_email_confirmation: false,
        invites_enabled: false,
        updated_at: Utc::now(),
        updated_by: None,
    };
    let saved = registration::save(&pool, &policy, Some(admin.as_str()))
        .await
        .expect("first save");
    assert!(saved.registrations_open);
    assert!(saved.approval_required);
    assert!(!saved.require_email_confirmation);
    assert!(!saved.invites_enabled);
    assert_eq!(saved.updated_by.as_deref(), Some(admin.as_str()));

    let loaded = registration::load(&pool, false, false)
        .await
        .expect("load saved");
    assert_eq!(loaded.registrations_open, saved.registrations_open);
    assert_eq!(loaded.approval_required, saved.approval_required);
    assert_eq!(loaded.invites_enabled, saved.invites_enabled);

    let changed = RegistrationPolicy {
        registrations_open: false,
        approval_required: false,
        require_email_confirmation: true,
        invites_enabled: true,
        ..saved
    };
    let saved = registration::save(&pool, &changed, admin.as_str())
        .await
        .expect("second save");
    assert!(!saved.registrations_open);
    assert!(!saved.approval_required);
    assert!(saved.require_email_confirmation);
    assert!(saved.invites_enabled);
    assert_eq!(saved.updated_by.as_deref(), Some(admin.as_str()));

    let rows: i64 = sqlx::query_scalar("SELECT count(*) FROM registration_policy")
        .fetch_one(&pool)
        .await
        .expect("count policy rows");
    assert_eq!(rows, 1, "the policy is a singleton");
}

#[sqlx::test(migrations = "./migrations")]
async fn invitation_validity_tracks_uses_and_expiry(pool: sqlx::PgPool) {
    let creator = account(&pool, "creator").await;
    invites::create(
        &pool,
        "invite-1",
        "live-code",
        &creator,
        1,
        Some(Utc::now() + Duration::hours(1)),
        "test",
    )
    .await
    .expect("create invite");
    assert!(invites::is_valid(&pool, "live-code")
        .await
        .expect("check valid"));
    assert!(invites::consume(&pool, "live-code").await.expect("consume"));
    assert!(!invites::is_valid(&pool, "live-code")
        .await
        .expect("check spent"));
    assert!(!invites::consume(&pool, "live-code")
        .await
        .expect("consume again"));

    invites::create(
        &pool,
        "invite-2",
        "expired-code",
        &creator,
        1,
        Some(Utc::now() - Duration::hours(1)),
        "expired",
    )
    .await
    .expect("create expired invite");
    assert!(!invites::is_valid(&pool, "expired-code")
        .await
        .expect("check expired"));
    assert!(!invites::is_valid(&pool, "missing")
        .await
        .expect("check missing"));
}
