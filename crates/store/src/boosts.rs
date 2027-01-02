//! Native boost graph storage and remote backfill progress.
//!
//! Boost edges live in `status_boost` independently of whether a timeline wrapper row was
//! synthesized in `status`, so booster lists and counts stay accurate even when only the
//! graph edge was backfilled.

use chrono::{DateTime, Utc};
use sqlx::{FromRow, PgPool};

/// One `(status_id, account_id)` edge in `status_boost`.
#[derive(Debug, Clone, PartialEq, Eq, FromRow)]
pub struct BoostEdgeRow {
    pub status_id: String,
    pub account_id: String,
    pub boost_status_id: Option<String>,
    pub activity_uri: Option<String>,
    pub local: bool,
    pub created_at: DateTime<Utc>,
}

/// Saved remote backfill cursor and completion timestamp for one status's boost list.
#[derive(Debug, Clone, PartialEq, Eq, FromRow)]
pub struct BackfillState {
    pub next_cursor: Option<String>,
    pub completed_at: Option<DateTime<Utc>>,
}

/// Records a boost edge and refreshes `status.reblogs_count` when newly inserted.
///
/// Returns `true` when a new edge was inserted, or `false` when the `(status_id, account_id)`
/// edge already existed.
pub async fn record_edge(
    pool: &PgPool,
    status_id: &str,
    account_id: &str,
    boost_status_id: Option<&str>,
    activity_uri: Option<&str>,
    local: bool,
    created_at: Option<DateTime<Utc>>,
) -> Result<bool, sqlx::Error> {
    let mut tx = pool.begin().await?;
    // When the source did not publish a boost time, use the boosted status's own source
    // time instead of stamping a backfill wall-clock into historical ordering.
    let inserted = sqlx::query(
        "INSERT INTO status_boost \
             (status_id, account_id, boost_status_id, activity_uri, local, created_at) \
         VALUES ($1, $2, $3, $4, $5, \
                 COALESCE($6, (SELECT created_at FROM status WHERE id = $1))) \
         ON CONFLICT (status_id, account_id) DO NOTHING",
    )
    .bind(status_id)
    .bind(account_id)
    .bind(boost_status_id)
    .bind(activity_uri)
    .bind(local)
    .bind(created_at)
    .execute(&mut *tx)
    .await?
    .rows_affected()
        > 0;
    if inserted {
        sqlx::query(
            "UPDATE status SET reblogs_count = \
                 (SELECT count(*) FROM status_boost WHERE status_id = $1), \
                 last_touched_at = now() \
             WHERE id = $1 AND deleted_at IS NULL",
        )
        .bind(status_id)
        .execute(&mut *tx)
        .await?;
    }
    tx.commit().await?;
    Ok(inserted)
}

/// Removes a boost edge and refreshes `status.reblogs_count` when a row was deleted.
///
/// Returns `true` when an edge was removed, or `false` when no matching edge existed.
pub async fn remove_edge(
    pool: &PgPool,
    status_id: &str,
    account_id: &str,
) -> Result<bool, sqlx::Error> {
    let mut tx = pool.begin().await?;
    let removed = sqlx::query("DELETE FROM status_boost WHERE status_id = $1 AND account_id = $2")
        .bind(status_id)
        .bind(account_id)
        .execute(&mut *tx)
        .await?
        .rows_affected()
        > 0;
    if removed {
        sqlx::query(
            "UPDATE status SET reblogs_count = \
                 (SELECT count(*) FROM status_boost WHERE status_id = $1), \
                 last_touched_at = now() \
             WHERE id = $1 AND deleted_at IS NULL",
        )
        .bind(status_id)
        .execute(&mut *tx)
        .await?;
    }
    tx.commit().await?;
    Ok(removed)
}

/// Returns boost edges for live statuses boosted by `account_id`, newest first.
///
/// The keyset cursor is a status id from the previous page; its own edge's
/// `(created_at, status_id)` tuple is resolved for the same account so the filter matches
/// the `ORDER BY sb.created_at DESC, sb.status_id DESC` ordering exactly.
pub async fn boosted_statuses_of(
    pool: &PgPool,
    account_id: &str,
    max_id: Option<&str>,
    offset: i64,
    limit: i64,
) -> Result<Vec<BoostEdgeRow>, sqlx::Error> {
    sqlx::query_as::<_, BoostEdgeRow>(
        "SELECT sb.status_id, sb.account_id, sb.boost_status_id, sb.activity_uri, \
                sb.local, sb.created_at \
           FROM status_boost sb \
           JOIN status s ON s.id = sb.status_id \
          WHERE sb.account_id = $1 \
            AND s.deleted_at IS NULL \
            AND ($2::text IS NULL OR (sb.created_at, sb.status_id) < ( \
                SELECT cursor.created_at, cursor.status_id \
                  FROM status_boost cursor \
                 WHERE cursor.account_id = $1 AND cursor.status_id = $2 \
            )) \
          ORDER BY sb.created_at DESC, sb.status_id DESC \
          LIMIT $3 OFFSET $4",
    )
    .bind(account_id)
    .bind(max_id)
    .bind(limit)
    .bind(offset)
    .fetch_all(pool)
    .await
}

/// Returns the number of stored boost edges for `status_id`.
pub async fn count_for_status(pool: &PgPool, status_id: &str) -> Result<i64, sqlx::Error> {
    sqlx::query_scalar("SELECT count(*) FROM status_boost WHERE status_id = $1")
        .bind(status_id)
        .fetch_one(pool)
        .await
}

/// Returns the persisted remote boost backfill state for `status_id`, if any.
pub async fn backfill_state(
    pool: &PgPool,
    status_id: &str,
) -> Result<Option<BackfillState>, sqlx::Error> {
    sqlx::query_as::<_, BackfillState>(
        "SELECT next_cursor, completed_at FROM status_boost_backfill WHERE status_id = $1",
    )
    .bind(status_id)
    .fetch_optional(pool)
    .await
}

/// Saves the resume cursor for a status's remote boost backfill walk.
pub async fn save_backfill_cursor(
    pool: &PgPool,
    status_id: &str,
    next_cursor: Option<&str>,
) -> Result<(), sqlx::Error> {
    sqlx::query(
        "INSERT INTO status_boost_backfill (status_id, next_cursor, updated_at) \
         VALUES ($1, $2, now()) \
         ON CONFLICT (status_id) DO UPDATE \
            SET next_cursor = EXCLUDED.next_cursor, updated_at = now()",
    )
    .bind(status_id)
    .bind(next_cursor)
    .execute(pool)
    .await?;
    Ok(())
}

/// Marks a status's remote boost backfill walk as complete and clears its cursor.
pub async fn mark_backfill_complete(pool: &PgPool, status_id: &str) -> Result<(), sqlx::Error> {
    sqlx::query(
        "INSERT INTO status_boost_backfill (status_id, next_cursor, completed_at, updated_at) \
         VALUES ($1, NULL, now(), now()) \
         ON CONFLICT (status_id) DO UPDATE \
            SET next_cursor = NULL, completed_at = now(), updated_at = now()",
    )
    .bind(status_id)
    .execute(pool)
    .await?;
    Ok(())
}
