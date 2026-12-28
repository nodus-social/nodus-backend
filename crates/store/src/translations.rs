//! Prunable database-backed translation cache (`translations` table).

use chrono::{DateTime, Utc};
use sqlx::{FromRow, PgPool};

#[derive(Debug, Clone, FromRow)]
pub struct TranslationRow {
    pub content_hash: String,
    pub target_lang: String,
    pub detected_language: Option<String>,
    pub content: String,
    pub spoiler: Option<String>,
    pub provider: String,
    pub created_at: DateTime<Utc>,
    pub last_accessed_at: DateTime<Utc>,
}

/// Fetches a cached translation and refreshes `last_accessed_at` so active entries
/// survive pruning.
pub async fn get(
    pool: &PgPool,
    content_hash: &str,
    target_lang: &str,
) -> Result<Option<TranslationRow>, sqlx::Error> {
    sqlx::query_as::<_, TranslationRow>(
        "UPDATE translations
         SET last_accessed_at = now()
         WHERE content_hash = $1 AND target_lang = $2
         RETURNING content_hash, target_lang, detected_language, content, spoiler, provider, created_at, last_accessed_at",
    )
    .bind(content_hash)
    .bind(target_lang)
    .fetch_optional(pool)
    .await
}

/// Inserts or updates a cached translation.
pub async fn put(
    pool: &PgPool,
    content_hash: &str,
    target_lang: &str,
    detected_language: Option<&str>,
    content: &str,
    spoiler: Option<&str>,
    provider: &str,
) -> Result<(), sqlx::Error> {
    sqlx::query(
        "INSERT INTO translations (content_hash, target_lang, detected_language, content, spoiler, provider)
         VALUES ($1, $2, $3, $4, $5, $6)
         ON CONFLICT (content_hash, target_lang) DO UPDATE
         SET detected_language = EXCLUDED.detected_language,
             content = EXCLUDED.content,
             spoiler = EXCLUDED.spoiler,
             provider = EXCLUDED.provider,
             last_accessed_at = now()",
    )
    .bind(content_hash)
    .bind(target_lang)
    .bind(detected_language)
    .bind(content)
    .bind(spoiler)
    .bind(provider)
    .execute(pool)
    .await?;
    Ok(())
}

/// Prunes cached translations that have not been accessed within `retention_days`.
pub async fn prune_older_than(pool: &PgPool, retention_days: i64) -> Result<u64, sqlx::Error> {
    let result = sqlx::query(
        "DELETE FROM translations
         WHERE last_accessed_at < now() - make_interval(days => $1)",
    )
    .bind(i32::try_from(retention_days.max(1)).unwrap_or(i32::MAX))
    .execute(pool)
    .await?;
    Ok(result.rows_affected())
}
