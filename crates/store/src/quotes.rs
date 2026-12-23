//! Stored quote-post relations.
//!
//! A quote is one row keyed by the quoting status. Most quotes resolve to a local status
//! id on ingest, but the quoted note may not have been fetched yet (or the fetch may have
//! failed), so the quoted URI is always stored. Reads resolve either the stored id or a
//! status whose canonical URI matches, and ignore tombstoned targets.

use std::collections::HashMap;

use sqlx::{FromRow, PgPool};

/// One stored quote relation, with the target resolved against live statuses.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QuoteLink {
    /// The quoting status id.
    pub status_id: String,
    /// The quoted note's canonical URI.
    pub quoted_uri: String,
    /// The quoted status id when that target exists and is not deleted.
    pub target_id: Option<String>,
}

/// A status's raw stored quote relation.
#[derive(Debug, Clone, PartialEq, Eq, FromRow)]
pub struct StatusQuote {
    pub status_id: String,
    pub quoted_status_id: Option<String>,
    pub quoted_uri: String,
}

/// Saves or replaces the quote relation for `status_id`.
///
/// A self-reference is stored as an unresolved URI rather than an invalid id: the row is
/// then harmless, and a caller that somehow supplied a cycle cannot create a self-loop.
pub async fn save(
    pool: &PgPool,
    status_id: &str,
    quoted_status_id: Option<&str>,
    quoted_uri: &str,
) -> Result<(), sqlx::Error> {
    let quoted_status_id = quoted_status_id.filter(|id| *id != status_id);
    sqlx::query(
        "INSERT INTO status_quote (status_id, quoted_status_id, quoted_uri) \
         VALUES ($1, $2, $3) \
         ON CONFLICT (status_id) DO UPDATE SET \
             quoted_status_id = EXCLUDED.quoted_status_id, \
             quoted_uri = EXCLUDED.quoted_uri",
    )
    .bind(status_id)
    .bind(quoted_status_id)
    .bind(quoted_uri)
    .execute(pool)
    .await?;
    Ok(())
}

/// Removes the quote relation of a status, when it has one.
pub async fn remove(pool: &PgPool, status_id: &str) -> Result<(), sqlx::Error> {
    sqlx::query("DELETE FROM status_quote WHERE status_id = $1")
        .bind(status_id)
        .execute(pool)
        .await?;
    Ok(())
}

/// One status's quote relation with its target resolved, or `None` for a non-quote.
pub async fn link(pool: &PgPool, status_id: &str) -> Result<Option<QuoteLink>, sqlx::Error> {
    let ids = [status_id.to_owned()];
    let mut links = links_for(pool, &ids).await?;
    Ok(links.remove(status_id))
}

/// The quote relations of many statuses, each target resolved, keyed by quoting status id.
///
/// The resolution falls back to the URI join, so a quote stored before its target arrived
/// starts rendering without a rewrite. A quoted status that is tombstoned resolves to
/// `None` rather than resurrecting a deleted post.
pub async fn links_for(
    pool: &PgPool,
    status_ids: &[String],
) -> Result<HashMap<String, QuoteLink>, sqlx::Error> {
    if status_ids.is_empty() {
        return Ok(HashMap::new());
    }
    let rows: Vec<(String, String, Option<String>)> = sqlx::query_as(
        "SELECT q.status_id, q.quoted_uri, COALESCE(direct.id, by_uri.id) \
           FROM status_quote q \
           LEFT JOIN status direct \
             ON direct.id = q.quoted_status_id AND direct.deleted_at IS NULL \
           LEFT JOIN status by_uri \
             ON by_uri.uri = q.quoted_uri AND by_uri.deleted_at IS NULL \
          WHERE q.status_id = ANY($1)",
    )
    .bind(status_ids)
    .fetch_all(pool)
    .await?;
    Ok(rows
        .into_iter()
        .map(|(status_id, quoted_uri, target_id)| {
            (
                status_id.clone(),
                QuoteLink {
                    status_id,
                    quoted_uri,
                    target_id,
                },
            )
        })
        .collect())
}

/// The resolved quoted status id of one status, when its target is live.
pub async fn target_id(pool: &PgPool, status_id: &str) -> Result<Option<String>, sqlx::Error> {
    Ok(link(pool, status_id).await?.and_then(|link| link.target_id))
}

/// Resolved quoted status ids for many quoting statuses, keyed by quoting status id.
pub async fn target_ids(
    pool: &PgPool,
    status_ids: &[String],
) -> Result<HashMap<String, String>, sqlx::Error> {
    Ok(links_for(pool, status_ids)
        .await?
        .into_iter()
        .filter_map(|(status_id, link)| link.target_id.map(|target| (status_id, target)))
        .collect())
}

/// The raw quote row for one status, including a target id that may be stale or deleted.
pub async fn by_status(pool: &PgPool, status_id: &str) -> Result<Option<StatusQuote>, sqlx::Error> {
    sqlx::query_as(
        "SELECT status_id, quoted_status_id, quoted_uri FROM status_quote \
          WHERE status_id = $1",
    )
    .bind(status_id)
    .fetch_optional(pool)
    .await
}

/// The raw quote rows for many statuses, keyed by quoting status id.
pub async fn by_statuses(
    pool: &PgPool,
    status_ids: &[String],
) -> Result<HashMap<String, StatusQuote>, sqlx::Error> {
    if status_ids.is_empty() {
        return Ok(HashMap::new());
    }
    let rows = sqlx::query_as::<_, StatusQuote>(
        "SELECT status_id, quoted_status_id, quoted_uri FROM status_quote \
          WHERE status_id = ANY($1)",
    )
    .bind(status_ids)
    .fetch_all(pool)
    .await?;
    Ok(rows
        .into_iter()
        .map(|row| (row.status_id.clone(), row))
        .collect())
}
