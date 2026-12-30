//! Durable per-order remote profile backfill state.
//!
//! A profile can be read newest-first, oldest-first, most-liked or most-boosted. The
//! default outbox cursor lives on `account`; these rows let each requested order record
//! its own pending/complete/failed state and retry window without resetting or racing
//! the default walk.

use chrono::{DateTime, Utc};
use sqlx::{FromRow, PgPool};

/// The four order kinds the profile API can request.
pub const ORDER_NEWEST: &str = "newest";
pub const ORDER_OLDEST: &str = "oldest";
pub const ORDER_LIKED: &str = "liked";
pub const ORDER_BOOSTED: &str = "boosted";

/// One order's stored backfill state.
#[derive(Debug, Clone, PartialEq, Eq, FromRow)]
pub struct BackfillOrderRow {
    pub account_id: String,
    pub order_kind: String,
    pub cursor: Option<String>,
    pub state: String,
    pub failure_count: i32,
    pub retry_after: Option<DateTime<Utc>>,
    pub last_error: Option<String>,
    pub updated_at: DateTime<Utc>,
    pub completed_at: Option<DateTime<Utc>>,
}

const ORDER_COLUMNS: &str = "account_id, order_kind, cursor, state, failure_count, \
     retry_after, last_error, updated_at, completed_at";

/// One order's state row, when it exists.
pub async fn get(
    pool: &PgPool,
    account_id: &str,
    order_kind: &str,
) -> Result<Option<BackfillOrderRow>, sqlx::Error> {
    let sql = format!(
        "SELECT {ORDER_COLUMNS} FROM account_backfill_order \
          WHERE account_id = $1 AND order_kind = $2"
    );
    sqlx::query_as::<_, BackfillOrderRow>(&sql)
        .bind(account_id)
        .bind(order_kind)
        .fetch_optional(pool)
        .await
}

/// Records that an order still has work queued, preserving/resuming its cursor.
pub async fn mark_pending(
    pool: &PgPool,
    account_id: &str,
    order_kind: &str,
    cursor: Option<&str>,
) -> Result<BackfillOrderRow, sqlx::Error> {
    let sql = format!(
        "INSERT INTO account_backfill_order \
             (account_id, order_kind, cursor, state, updated_at) \
         VALUES ($1, $2, $3, 'pending', now()) \
         ON CONFLICT (account_id, order_kind) DO UPDATE \
            SET cursor = COALESCE(EXCLUDED.cursor, account_backfill_order.cursor), \
                state = 'pending', retry_after = NULL, last_error = NULL, \
                completed_at = NULL, updated_at = now() \
         RETURNING {ORDER_COLUMNS}"
    );
    sqlx::query_as::<_, BackfillOrderRow>(&sql)
        .bind(account_id)
        .bind(order_kind)
        .bind(cursor)
        .fetch_one(pool)
        .await
}

/// Marks one order complete and clears its resume cursor.
pub async fn mark_complete(
    pool: &PgPool,
    account_id: &str,
    order_kind: &str,
) -> Result<BackfillOrderRow, sqlx::Error> {
    let sql = format!(
        "INSERT INTO account_backfill_order \
             (account_id, order_kind, state, completed_at, updated_at) \
         VALUES ($1, $2, 'complete', now(), now()) \
         ON CONFLICT (account_id, order_kind) DO UPDATE \
            SET state = 'complete', cursor = NULL, retry_after = NULL, \
                last_error = NULL, completed_at = now(), updated_at = now() \
         RETURNING {ORDER_COLUMNS}"
    );
    sqlx::query_as::<_, BackfillOrderRow>(&sql)
        .bind(account_id)
        .bind(order_kind)
        .fetch_one(pool)
        .await
}

/// Records a failed attempt and the earliest time a retry is allowed.
pub async fn mark_failed(
    pool: &PgPool,
    account_id: &str,
    order_kind: &str,
    cursor: Option<&str>,
    error: &str,
    retry_after: DateTime<Utc>,
) -> Result<BackfillOrderRow, sqlx::Error> {
    let sql = format!(
        "INSERT INTO account_backfill_order \
             (account_id, order_kind, cursor, state, failure_count, retry_after, \
              last_error, updated_at) \
         VALUES ($1, $2, $3, 'failed', 1, $4, $5, now()) \
         ON CONFLICT (account_id, order_kind) DO UPDATE \
            SET cursor = COALESCE($3, account_backfill_order.cursor), \
                state = 'failed', failure_count = account_backfill_order.failure_count + 1, \
                retry_after = $4, last_error = $5, completed_at = NULL, updated_at = now() \
         RETURNING {ORDER_COLUMNS}"
    );
    sqlx::query_as::<_, BackfillOrderRow>(&sql)
        .bind(account_id)
        .bind(order_kind)
        .bind(cursor)
        .bind(retry_after)
        .bind(error)
        .fetch_one(pool)
        .await
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::Duration;

    #[sqlx::test(migrations = "./migrations")]
    async fn an_order_state_tracks_pending_failed_and_complete_independently(pool: PgPool) {
        let account = crate::accounts::insert(
            &pool,
            &crate::accounts::NewAccount {
                username: "order_state",
                display_name: "Order",
                note: "",
                bot: false,
                locked: false,
            },
        )
        .await
        .expect("seed account")
        .id;

        let pending = mark_pending(&pool, &account, ORDER_OLDEST, Some("page-2"))
            .await
            .expect("mark oldest pending");
        assert_eq!(pending.state, "pending");
        assert_eq!(pending.cursor.as_deref(), Some("page-2"));
        assert!(get(&pool, &account, ORDER_NEWEST)
            .await
            .expect("read untouched order")
            .is_none());

        let retry_at = Utc::now() + Duration::seconds(60);
        let failed = mark_failed(
            &pool,
            &account,
            ORDER_LIKED,
            Some("rank-cursor"),
            "rate limited",
            retry_at,
        )
        .await
        .expect("mark liked failed");
        assert_eq!(failed.state, "failed");
        assert_eq!(failed.failure_count, 1);
        assert_eq!(failed.retry_after, Some(retry_at));
        assert_eq!(failed.cursor.as_deref(), Some("rank-cursor"));

        let complete = mark_complete(&pool, &account, ORDER_OLDEST)
            .await
            .expect("mark oldest complete");
        assert_eq!(complete.state, "complete");
        assert_eq!(complete.cursor, None);
        assert!(complete.completed_at.is_some());
        assert_eq!(
            get(&pool, &account, ORDER_LIKED)
                .await
                .expect("liked state remains")
                .expect("liked row")
                .state,
            "failed"
        );
    }
}
