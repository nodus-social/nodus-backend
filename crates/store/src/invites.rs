//! Registration invitations (`invites` table).

use chrono::{DateTime, Utc};
use serde::Serialize;
use sqlx::{FromRow, PgPool};

#[derive(Debug, Clone, Serialize, FromRow)]
pub struct InviteRow {
    pub id: String,
    pub code: String,
    pub created_by: String,
    pub max_uses: i32,
    pub uses: i32,
    pub expires_at: Option<DateTime<Utc>>,
    pub note: String,
    pub created_at: DateTime<Utc>,
}

pub async fn list(pool: &PgPool) -> Result<Vec<InviteRow>, sqlx::Error> {
    sqlx::query_as::<_, InviteRow>(
        "SELECT id, code, created_by, max_uses, uses, expires_at, note, created_at
         FROM invites
         ORDER BY created_at DESC
         LIMIT 200",
    )
    .fetch_all(pool)
    .await
}

pub async fn create(
    pool: &PgPool,
    id: &str,
    code: &str,
    created_by: &str,
    max_uses: i32,
    expires_at: Option<DateTime<Utc>>,
    note: &str,
) -> Result<InviteRow, sqlx::Error> {
    sqlx::query_as::<_, InviteRow>(
        "INSERT INTO invites (id, code, created_by, max_uses, expires_at, note)
         VALUES ($1, $2, $3, $4, $5, $6)
         RETURNING id, code, created_by, max_uses, uses, expires_at, note, created_at",
    )
    .bind(id)
    .bind(code)
    .bind(created_by)
    .bind(max_uses.max(1))
    .bind(expires_at)
    .bind(note)
    .fetch_one(pool)
    .await
}

pub async fn revoke(pool: &PgPool, id: &str) -> Result<bool, sqlx::Error> {
    let result = sqlx::query("DELETE FROM invites WHERE id = $1")
        .bind(id)
        .execute(pool)
        .await?;
    Ok(result.rows_affected() > 0)
}

/// Atomically consumes one use of a valid, non-expired invite code.
/// Returns `true` if a use was consumed, `false` if the code is missing, exhausted, or expired.
pub async fn consume(pool: &PgPool, code: &str) -> Result<bool, sqlx::Error> {
    let result = sqlx::query(
        "UPDATE invites
         SET uses = uses + 1
         WHERE code = $1
           AND uses < max_uses
           AND (expires_at IS NULL OR expires_at > now())",
    )
    .bind(code.trim())
    .execute(pool)
    .await?;
    Ok(result.rows_affected() > 0)
}
