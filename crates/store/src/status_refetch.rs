//! Throttle state for on-demand resurrection of pruned remote status links.
//!
//! A soft-deleted remote status row keeps its id and canonical URI, so a direct link can
//! ask the origin for the post again. A failed attempt still records its timestamp here so
//! a dead link waits out the retry window instead of hammering the peer on every request;
//! a success leaves the row live, and if prune deletes it again a later read may retry
//! immediately.

use chrono::{DateTime, Duration, Utc};
use sqlx::{FromRow, PgPool};

/// How long a failed refetch is left alone before another request may try again.
pub const RETRY_AFTER_FAILURE: Duration = Duration::minutes(30);

/// The cooldown row for one status id.
#[derive(Debug, Clone, PartialEq, Eq, FromRow)]
pub struct RefetchState {
    pub status_id: String,
    pub attempted_at: DateTime<Utc>,
    pub failed: bool,
    pub last_error: Option<String>,
}

/// The stored cooldown state, or `None` when the status has never been refetched.
pub async fn state(pool: &PgPool, status_id: &str) -> Result<Option<RefetchState>, sqlx::Error> {
    sqlx::query_as::<_, RefetchState>(
        "SELECT status_id, attempted_at, failed, last_error \
           FROM status_refetch WHERE status_id = $1",
    )
    .bind(status_id)
    .fetch_optional(pool)
    .await
}

/// Whether the last attempt says another refetch is due at `now`.
///
/// A failed attempt waits out [`RETRY_AFTER_FAILURE`]. A successful attempt means the row
/// was restored live; the trigger only asks again after prune has deleted it again, so a
/// remembered success never blocks a genuinely new resurrection.
#[must_use]
pub fn is_due(state: Option<&RefetchState>, now: DateTime<Utc>) -> bool {
    let Some(state) = state else {
        return true;
    };
    if state.failed {
        now - state.attempted_at >= RETRY_AFTER_FAILURE
    } else {
        true
    }
}

/// Whether this status is due for another refetch attempt.
pub async fn due(pool: &PgPool, status_id: &str) -> Result<bool, sqlx::Error> {
    let current = state(pool, status_id).await?;
    Ok(is_due(current.as_ref(), Utc::now()))
}

/// Records that a refetch restored the status.
pub async fn mark_success(pool: &PgPool, status_id: &str) -> Result<(), sqlx::Error> {
    sqlx::query(
        "INSERT INTO status_refetch (status_id, attempted_at, failed, last_error) \
         VALUES ($1, now(), false, NULL) \
         ON CONFLICT (status_id) DO UPDATE SET attempted_at = now(), failed = false, \
             last_error = NULL",
    )
    .bind(status_id)
    .execute(pool)
    .await?;
    Ok(())
}

/// Records that a refetch failed, so the next attempt waits out the retry window.
pub async fn mark_failed(pool: &PgPool, status_id: &str, error: &str) -> Result<(), sqlx::Error> {
    sqlx::query(
        "INSERT INTO status_refetch (status_id, attempted_at, failed, last_error) \
         VALUES ($1, now(), true, $2) \
         ON CONFLICT (status_id) DO UPDATE SET attempted_at = now(), failed = true, \
             last_error = $2",
    )
    .bind(status_id)
    .bind(error)
    .execute(pool)
    .await?;
    Ok(())
}

#[cfg(test)]
mod tests;
