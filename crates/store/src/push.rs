//! Web Push subscriptions: where a browser wants notifications delivered.
//!
//! One row per (account, endpoint). The endpoint is the browser's own push service URL and
//! the two key columns are the material a sender encrypts with; this module stores them and
//! nothing more, because delivery and encryption are slice 2. The store is still the place
//! that owns the rule "a second POST of the same endpoint updates rather than duplicates":
//! [`upsert`] is one statement on the unique `(account_id, endpoint)` pair.

use chrono::{DateTime, Utc};
use serde_json::Value;
use sqlx::{FromRow, PgPool};

/// One stored subscription.
#[derive(Debug, Clone, FromRow)]
pub struct SubscriptionRow {
    pub id: String,
    pub account_id: String,
    pub endpoint: String,
    pub p256dh: String,
    pub auth: String,
    pub alerts: Value,
    pub user_agent: Option<String>,
    pub created_at: DateTime<Utc>,
    pub last_success_at: Option<DateTime<Utc>>,
    pub failure_count: i32,
}

const COLUMNS: &str = "id, account_id, endpoint, p256dh, auth, alerts, user_agent, \
                       created_at, last_success_at, failure_count";

/// Every subscription this account has, newest first.
///
/// A browser profile is a subscription, so the list is the account's device list. Ordering
/// by creation keeps the newest first, which is also the row [`get`] answers.
pub async fn list(pool: &PgPool, account_id: &str) -> Result<Vec<SubscriptionRow>, sqlx::Error> {
    sqlx::query_as::<_, SubscriptionRow>(&format!(
        "SELECT {COLUMNS} FROM push_subscription \
          WHERE account_id = $1 ORDER BY created_at DESC, id DESC"
    ))
    .bind(account_id)
    .fetch_all(pool)
    .await
}

/// The account's current subscription, or `None`.
///
/// Mastodon's `GET /api/v1/push/subscription` answers one entity without naming an
/// endpoint. This instance may hold several (one per browser), so "current" is the most
/// recently created row; [`list`] is the full device list behind it.
pub async fn get(pool: &PgPool, account_id: &str) -> Result<Option<SubscriptionRow>, sqlx::Error> {
    sqlx::query_as::<_, SubscriptionRow>(&format!(
        "SELECT {COLUMNS} FROM push_subscription \
          WHERE account_id = $1 ORDER BY created_at DESC, id DESC LIMIT 1"
    ))
    .bind(account_id)
    .fetch_optional(pool)
    .await
}

/// Creates the row, or updates the one already at this endpoint.
///
/// Browsers rotate their keys under a stable endpoint, so the conflict branch replaces both
/// key columns and the alert map. A resubscribe is a fresh start for the delivery counters:
/// the old key has never succeeded, and the old failures say nothing about the new one. The
/// `id` and `created_at` stay, so the same browser remains the same subscription to a
/// client that wrote it down.
pub async fn upsert(
    pool: &PgPool,
    account_id: &str,
    endpoint: &str,
    p256dh: &str,
    auth: &str,
    alerts: &Value,
    user_agent: Option<&str>,
) -> Result<SubscriptionRow, sqlx::Error> {
    sqlx::query_as::<_, SubscriptionRow>(&format!(
        "INSERT INTO push_subscription \
             (id, account_id, endpoint, p256dh, auth, alerts, user_agent) \
         VALUES ($1, $2, $3, $4, $5, $6, $7) \
         ON CONFLICT (account_id, endpoint) DO UPDATE \
            SET p256dh = EXCLUDED.p256dh, \
                auth = EXCLUDED.auth, \
                alerts = EXCLUDED.alerts, \
                user_agent = COALESCE(EXCLUDED.user_agent, push_subscription.user_agent), \
                last_success_at = NULL, \
                failure_count = 0 \
         RETURNING {COLUMNS}"
    ))
    .bind(nodus_server_core::Id::new().to_string())
    .bind(account_id)
    .bind(endpoint)
    .bind(p256dh)
    .bind(auth)
    .bind(alerts)
    .bind(user_agent)
    .fetch_one(pool)
    .await
}

/// Replaces the alert map of the account's current subscription.
///
/// `PUT /api/v1/push/subscription` carries alerts only. `None` means there is no row to
/// update, which the API answers as Mastodon's 404.
pub async fn update_alerts(
    pool: &PgPool,
    account_id: &str,
    alerts: &Value,
) -> Result<Option<SubscriptionRow>, sqlx::Error> {
    sqlx::query_as::<_, SubscriptionRow>(&format!(
        "UPDATE push_subscription SET alerts = $2 \
          WHERE id = ( \
              SELECT id FROM push_subscription \
               WHERE account_id = $1 ORDER BY created_at DESC, id DESC LIMIT 1 \
          ) \
         RETURNING {COLUMNS}"
    ))
    .bind(account_id)
    .bind(alerts)
    .fetch_optional(pool)
    .await
}

/// Removes one subscription. `false` means the pair was already gone.
///
/// The account id is part of the predicate, so one account can never delete another's row
/// even if it learns the endpoint.
pub async fn delete(pool: &PgPool, account_id: &str, endpoint: &str) -> Result<bool, sqlx::Error> {
    let result =
        sqlx::query("DELETE FROM push_subscription WHERE account_id = $1 AND endpoint = $2")
            .bind(account_id)
            .bind(endpoint)
            .execute(pool)
            .await?;
    Ok(result.rows_affected() == 1)
}

/// Records a delivery the push service accepted. A success also clears the failure count:
/// the endpoint works, and ten old transient errors must not retire it on the next one.
pub async fn record_success(
    pool: &PgPool,
    account_id: &str,
    endpoint: &str,
) -> Result<(), sqlx::Error> {
    sqlx::query(
        "UPDATE push_subscription SET last_success_at = now(), failure_count = 0 \
          WHERE account_id = $1 AND endpoint = $2",
    )
    .bind(account_id)
    .bind(endpoint)
    .execute(pool)
    .await?;
    Ok(())
}

/// Counts one failed delivery. The row survives on purpose: a stale endpoint is identified
/// (its count is high) and retired by the delivery slice, not by the failure that noticed it.
pub async fn record_failure(
    pool: &PgPool,
    account_id: &str,
    endpoint: &str,
) -> Result<Option<SubscriptionRow>, sqlx::Error> {
    sqlx::query_as::<_, SubscriptionRow>(&format!(
        "UPDATE push_subscription SET failure_count = failure_count + 1 \
          WHERE account_id = $1 AND endpoint = $2 \
         RETURNING {COLUMNS}"
    ))
    .bind(account_id)
    .bind(endpoint)
    .fetch_optional(pool)
    .await
}

/// One notification waiting to be pushed.
#[derive(Debug, Clone, FromRow)]
pub struct OutboxRow {
    pub id: String,
    pub account_id: String,
    pub notification_id: String,
    pub kind: String,
}

/// The words a push shows and the identifiers a push has to route and coalesce on: the
/// actor's name, username and domain, the note a note-kind carries, the first part of a
/// live status and its content warning, and the notification's own target (`status_id`
/// for status kinds, `from_account_id` for account kinds). All optional except `id`
/// because a status or account may have been deleted between the notification and the
/// send.
#[derive(Debug, Clone, FromRow)]
pub struct NoticeRow {
    pub id: String,
    pub from_account_id: String,
    pub status_id: Option<String>,
    pub note: Option<String>,
    pub actor: Option<String>,
    pub actor_username: Option<String>,
    /// The remote host of the acting account, absent for one hosted here; a profile link
    /// has to name it or it points at a local account that does not exist.
    pub actor_domain: Option<String>,
    pub status_text: Option<String>,
    /// The status's content warning, empty when the author set none.
    pub status_spoiler: Option<String>,
    /// The username of the status's author, which is who a status permalink names.
    pub status_author: Option<String>,
    /// The remote host of the status's author, absent for a local author.
    pub status_author_domain: Option<String>,
}

/// Queues one notification for the push sender.
///
/// Called after the notification row commits. The queue is deliberately not part of the
/// notification's statement: a failure here is logged by the caller and loses only the
/// push, while the notification itself stays readable in the app.
pub async fn enqueue(
    pool: &PgPool,
    account_id: &str,
    notification_id: &str,
    kind: &str,
) -> Result<(), sqlx::Error> {
    sqlx::query(
        "INSERT INTO push_outbox (id, account_id, notification_id, kind) \
         VALUES ($1, $2, $3, $4)",
    )
    .bind(nodus_server_core::Id::new().to_string())
    .bind(account_id)
    .bind(notification_id)
    .bind(kind)
    .execute(pool)
    .await?;
    Ok(())
}

/// Leases up to `limit` unsent rows for one worker.
///
/// `FOR UPDATE SKIP LOCKED` plus the lease is what makes two replicas safe: a row another
/// worker holds is skipped rather than selected twice, and a worker that dies leaves its
/// rows claimable again once `claimed_until` passes.
pub async fn claim(
    pool: &PgPool,
    limit: i64,
    lease_seconds: i64,
) -> Result<Vec<OutboxRow>, sqlx::Error> {
    sqlx::query_as::<_, OutboxRow>(
        "UPDATE push_outbox \
            SET claimed_until = now() + ($2::bigint * interval '1 second') \
          WHERE id IN ( \
              SELECT id FROM push_outbox \
               WHERE sent_at IS NULL \
                 AND (claimed_until IS NULL OR claimed_until < now()) \
               ORDER BY created_at, id \
               FOR UPDATE SKIP LOCKED \
               LIMIT $1 \
          ) \
         RETURNING id, account_id, notification_id, kind",
    )
    .bind(limit)
    .bind(lease_seconds)
    .fetch_all(pool)
    .await
}

/// Marks one queue row done. Delivery is at-least-once: a crash between the HTTP call and
/// this update sends the same notification again on the next boot.
pub async fn mark_sent(pool: &PgPool, id: &str) -> Result<(), sqlx::Error> {
    sqlx::query(
        "UPDATE push_outbox SET sent_at = now(), claimed_until = NULL \
          WHERE id = $1 AND sent_at IS NULL",
    )
    .bind(id)
    .execute(pool)
    .await?;
    Ok(())
}

/// Records a queue-level failure (the payload could not be built or every attempt errored)
/// and leaves the row for a later pass.
pub async fn mark_attempt_failed(pool: &PgPool, id: &str, error: &str) -> Result<(), sqlx::Error> {
    sqlx::query(
        "UPDATE push_outbox \
            SET attempts = attempts + 1, last_error = $2, claimed_until = NULL \
          WHERE id = $1",
    )
    .bind(id)
    .bind(error)
    .execute(pool)
    .await?;
    Ok(())
}

/// The notification's text and actor, for the push payload.
pub async fn notice(
    pool: &PgPool,
    account_id: &str,
    notification_id: &str,
) -> Result<Option<NoticeRow>, sqlx::Error> {
    sqlx::query_as::<_, NoticeRow>(
        "SELECT n.id, n.from_account_id, n.status_id, n.note, \
                a.display_name AS actor, a.username AS actor_username, \
                a.domain AS actor_domain, \
                left(s.content, 280) AS status_text, s.spoiler_text AS status_spoiler, \
                author.username AS status_author, author.domain AS status_author_domain \
           FROM notification n \
           LEFT JOIN account a ON a.id = n.from_account_id \
           LEFT JOIN status s ON s.id = n.status_id AND s.deleted_at IS NULL \
           LEFT JOIN account author ON author.id = s.account_id \
          WHERE n.id = $1 AND n.account_id = $2",
    )
    .bind(notification_id)
    .bind(account_id)
    .fetch_optional(pool)
    .await
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::accounts::{self, NewAccount};

    async fn create_account(pool: &PgPool, label: &str) -> String {
        let username = format!("push_test_{label}_{}", nodus_server_core::Id::new()).to_lowercase();
        accounts::insert(
            pool,
            &NewAccount {
                username: &username,
                display_name: &username,
                note: "",
                bot: false,
                locked: false,
            },
        )
        .await
        .expect("insert account")
        .id
    }

    fn alerts(mention: bool) -> Value {
        serde_json::json!({
            "mention": mention,
            "reblog": true,
            "follow": true,
            "follow_request": true,
            "favourite": true,
            "poll": true,
            "status": true,
            "update": true,
            "admin.sign_up": true,
            "admin.report": true,
        })
    }

    #[sqlx::test(migrations = "./migrations")]
    async fn push_subscription_round_trips_and_a_repeat_upsert_updates_in_place(pool: PgPool) {
        let account = create_account(&pool, "round-trip").await;

        let first = upsert(
            &pool,
            &account,
            "https://push.example/one",
            "p256dh-one",
            "auth-one",
            &alerts(true),
            Some("Firefox on Linux"),
        )
        .await
        .expect("insert subscription");
        assert_eq!(first.failure_count, 0);
        assert_eq!(first.user_agent.as_deref(), Some("Firefox on Linux"));

        let second = upsert(
            &pool,
            &account,
            "https://push.example/one",
            "p256dh-two",
            "auth-two",
            &alerts(false),
            None,
        )
        .await
        .expect("upsert same endpoint");

        assert_eq!(
            second.id, first.id,
            "the same endpoint is the same subscription"
        );
        assert_eq!(second.p256dh, "p256dh-two");
        assert_eq!(second.auth, "auth-two");
        assert_eq!(second.alerts["mention"], Value::Bool(false));
        assert_eq!(
            second.user_agent.as_deref(),
            Some("Firefox on Linux"),
            "a repeat POST with no User-Agent keeps the name already stored"
        );

        let rows = list(&pool, &account).await.expect("list");
        assert_eq!(rows.len(), 1, "a repeat POST must not duplicate the row");
    }

    #[sqlx::test(migrations = "./migrations")]
    async fn push_rotated_key_replaces_the_old_one(pool: PgPool) {
        let account = create_account(&pool, "rotation").await;
        upsert(
            &pool,
            &account,
            "https://push.example/rotate",
            "old-key",
            "old-auth",
            &alerts(true),
            None,
        )
        .await
        .expect("insert");
        let rotated = upsert(
            &pool,
            &account,
            "https://push.example/rotate",
            "new-key",
            "new-auth",
            &alerts(true),
            None,
        )
        .await
        .expect("rotate");

        assert_eq!(rotated.p256dh, "new-key");
        assert_eq!(rotated.auth, "new-auth");
        let stored: Vec<String> =
            sqlx::query_scalar("SELECT p256dh FROM push_subscription WHERE account_id = $1")
                .bind(&account)
                .fetch_all(&pool)
                .await
                .expect("read back");
        assert_eq!(stored, vec!["new-key".to_owned()]);
    }

    #[sqlx::test(migrations = "./migrations")]
    async fn push_delete_removes_only_the_callers_row(pool: PgPool) {
        let alice = create_account(&pool, "delete-alice").await;
        let bob = create_account(&pool, "delete-bob").await;
        let endpoint = "https://push.example/shared-endpoint";

        upsert(
            &pool,
            &alice,
            endpoint,
            "alice-key",
            "alice-auth",
            &alerts(true),
            None,
        )
        .await
        .expect("alice");
        upsert(
            &pool,
            &bob,
            endpoint,
            "bob-key",
            "bob-auth",
            &alerts(true),
            None,
        )
        .await
        .expect("bob");

        assert!(delete(&pool, &alice, endpoint).await.expect("delete alice"));
        assert!(get(&pool, &alice).await.expect("alice get").is_none());
        let bobs = get(&pool, &bob)
            .await
            .expect("bob get")
            .expect("bob survives");
        assert_eq!(bobs.p256dh, "bob-key");
        assert!(
            !delete(&pool, &alice, endpoint)
                .await
                .expect("second delete"),
            "deleting an absent row is not an error but reports it removed nothing"
        );
    }

    #[sqlx::test(migrations = "./migrations")]
    async fn push_record_failure_increments_and_keeps_the_row(pool: PgPool) {
        let account = create_account(&pool, "failure").await;
        let endpoint = "https://push.example/failing";
        upsert(
            &pool,
            &account,
            endpoint,
            "key",
            "auth",
            &alerts(true),
            None,
        )
        .await
        .expect("insert");

        let first = record_failure(&pool, &account, endpoint)
            .await
            .expect("record")
            .expect("row still exists");
        let second = record_failure(&pool, &account, endpoint)
            .await
            .expect("record")
            .expect("row still exists");

        assert_eq!(first.failure_count, 1);
        assert_eq!(second.failure_count, 2);
        assert!(get(&pool, &account).await.expect("get").is_some());
        assert!(
            record_failure(&pool, &account, "https://push.example/absent")
                .await
                .expect("record absent")
                .is_none()
        );
    }

    /// A notice names the content warning and the remote domains of both the actor and
    /// the author; a status deleted before the send leaves no words or author behind.
    #[sqlx::test(migrations = "./migrations")]
    async fn notice_carries_the_cw_and_domains_and_ignores_a_deleted_status(pool: PgPool) {
        let recipient = create_account(&pool, "notice-recipient").await;
        let author = accounts::upsert_remote(
            &pool,
            &accounts::RemoteAccount {
                uri: "https://peer.test/users/bob",
                username: "bob",
                domain: "peer.test",
                display_name: "Bob",
                note: "",
                avatar_url: None,
                header_url: None,
                inbox_url: None,
                shared_inbox_url: None,
                public_key_pem: None,
                locked: false,
                bot: false,
            },
        )
        .await
        .expect("remote author")
        .id;
        let status = nodus_server_core::Id::new().to_string();
        let uri = format!("https://peer.test/notes/{status}");
        crate::statuses::upsert_remote(
            &pool,
            &crate::statuses::NewRemoteStatus {
                id: &status,
                account_id: &author,
                uri: &uri,
                content: "Hello world",
                content_html: "<p>Hello <b>world</b></p>",
                spoiler_text: "A warning",
                sensitive: true,
                visibility: "public",
                in_reply_to_id: None,
                in_reply_to_account_id: None,
                created_at: Utc::now(),
                language: None,
            },
        )
        .await
        .expect("status");
        crate::social::notify(&pool, &recipient, "mention", &author, Some(&status))
            .await
            .expect("notify");
        let notification: String = sqlx::query_scalar(
            "SELECT id FROM notification WHERE account_id = $1 AND kind = 'mention'",
        )
        .bind(&recipient)
        .fetch_one(&pool)
        .await
        .expect("notification");

        let row = notice(&pool, &recipient, &notification)
            .await
            .expect("notice")
            .expect("notice row");
        assert_eq!(row.actor_username.as_deref(), Some("bob"));
        assert_eq!(row.actor_domain.as_deref(), Some("peer.test"));
        assert_eq!(row.status_spoiler.as_deref(), Some("A warning"));
        assert_eq!(row.status_author.as_deref(), Some("bob"));
        assert_eq!(row.status_author_domain.as_deref(), Some("peer.test"));

        assert!(crate::statuses::delete_remote(&pool, &uri, &author)
            .await
            .expect("delete status"));
        let row = notice(&pool, &recipient, &notification)
            .await
            .expect("notice after delete")
            .expect("notification still exists");
        assert!(row.status_text.is_none(), "deleted status has no text");
        assert!(row.status_spoiler.is_none(), "deleted status has no CW");
        assert!(row.status_author.is_none(), "deleted status has no author");
    }
}
