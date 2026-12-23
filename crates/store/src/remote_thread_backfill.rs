//! Throttle state for remote thread backfill.
//!
//! A remote post's conversation is fetched lazily when its thread is opened. The state
//! lives in its own table keyed by the focal status so every `status` query stays as it
//! is, and a success is trusted for fifteen minutes while a failure is retried after one.

use chrono::{DateTime, Duration, Utc};
use sqlx::{FromRow, PgPool};

/// How long a successful thread backfill is trusted before a thread view asks again.
pub const TTL: Duration = Duration::minutes(15);
/// How long a failed attempt is left alone before the next try.
pub const RETRY_AFTER_FAILURE: Duration = Duration::minutes(1);

/// The throttle row for one focal status.
#[derive(Debug, Clone, PartialEq, Eq, FromRow)]
pub struct ThreadBackfillState {
    pub status_id: String,
    pub fetched_at: DateTime<Utc>,
    pub failed: bool,
    pub last_error: Option<String>,
}

/// The stored throttle state, or `None` when the thread has never been attempted.
pub async fn state(
    pool: &PgPool,
    status_id: &str,
) -> Result<Option<ThreadBackfillState>, sqlx::Error> {
    sqlx::query_as::<_, ThreadBackfillState>(
        "SELECT status_id, fetched_at, failed, last_error \
           FROM remote_thread_backfill WHERE status_id = $1",
    )
    .bind(status_id)
    .fetch_optional(pool)
    .await
}

/// Whether the last attempt says another one is due at `now`.
pub fn is_due(state: Option<&ThreadBackfillState>, now: DateTime<Utc>) -> bool {
    let Some(state) = state else {
        return true;
    };
    let age = now - state.fetched_at;
    if state.failed {
        age >= RETRY_AFTER_FAILURE
    } else {
        age >= TTL
    }
}

/// Whether the focal status is due for a backfill attempt.
pub async fn due(pool: &PgPool, status_id: &str) -> Result<bool, sqlx::Error> {
    let current = state(pool, status_id).await?;
    Ok(is_due(current.as_ref(), Utc::now()))
}

/// Records that a thread backfill finished.
pub async fn mark_complete(pool: &PgPool, status_id: &str) -> Result<(), sqlx::Error> {
    sqlx::query(
        "INSERT INTO remote_thread_backfill (status_id, fetched_at, failed, last_error) \
         VALUES ($1, now(), false, NULL) \
         ON CONFLICT (status_id) DO UPDATE SET fetched_at = now(), failed = false, \
             last_error = NULL",
    )
    .bind(status_id)
    .execute(pool)
    .await?;
    Ok(())
}

/// Records that a thread backfill failed, so the next attempt waits out the retry window.
pub async fn mark_failed(pool: &PgPool, status_id: &str, error: &str) -> Result<(), sqlx::Error> {
    sqlx::query(
        "INSERT INTO remote_thread_backfill (status_id, fetched_at, failed, last_error) \
         VALUES ($1, now(), true, $2) \
         ON CONFLICT (status_id) DO UPDATE SET fetched_at = now(), failed = true, \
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
