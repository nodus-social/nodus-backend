//! Storage layer for Nodus Sync Protocol v1 (`nodus.sync.v1`).
//!
//! All provider event logging, version tracking, lease management, public-only snapshot
//! and reconciliation queries, AP-suppression checks, 7-day compaction, and listener
//! subscription/idempotent-apply operations live here.
//!
//! Privacy invariant: public status queries MUST require `s.visibility = 'public'`,
//! `s.deleted_at IS NULL`, and either no group or a `public` `feed_group`. Never leak
//! DMs, followers-only posts, private groups/libraries, notifications, bookmarks, or
//! moderation state.

use std::collections::{BTreeMap, HashSet};

use chrono::{DateTime, Duration, Utc};
use nodus_server_core::Id;
use nodus_server_sdk::sync::{
    DeltaEvent, EntityKind, FetchEntity, FetchItemRef, FetchResponse, FilterMode, InventoryEntry,
    Lease, PayloadTier, ReconcileCheckItem, ReconcileCheckResponse, SyncFilter, SyncOp, SyncScope,
};
use serde_json::{json, Value};
use sqlx::types::Json;
use sqlx::PgPool;

use crate::remote_counts::{self, RemoteStatusCounts};
use crate::statuses::NewRemoteStatus;

/// Postgres `LISTEN`/`NOTIFY` channel notified on every appended `sync_event` row.
pub const SYNC_NOTIFY_CHANNEL: &str = "nodus_sync_events";

/// Stored provider lease row.
#[derive(Debug, Clone)]
pub struct LeaseRow {
    pub id: String,
    pub peer_domain: String,
    pub granted_scopes: Vec<String>,
    pub filter: SyncFilter,
    pub batch_window_ms: i32,
    pub suppress_ap_push: bool,
    pub payload_tier: String,
    pub max_inline_bytes: i32,
    pub max_events_per_sec: Option<i32>,
    pub max_bytes_per_sec: Option<i32>,
    pub cursor_seq: i64,
    pub created_at: DateTime<Utc>,
    pub expires_at: DateTime<Utc>,
    pub revoked_at: Option<DateTime<Utc>>,
}

impl LeaseRow {
    /// Converts a stored row into its canonical wire [`Lease`].
    #[must_use]
    pub fn to_wire(&self, denied_scopes: Vec<SyncScope>) -> Lease {
        let granted_scopes = self
            .granted_scopes
            .iter()
            .filter_map(|s| SyncScope::parse_str(s))
            .collect();
        let payload_tier = PayloadTier::parse_str(&self.payload_tier).unwrap_or_default();
        Lease {
            lease_id: self.id.clone(),
            peer_domain: self.peer_domain.clone(),
            granted_scopes,
            denied_scopes,
            filter: self.filter.clone(),
            batch_window_ms: u64::try_from(self.batch_window_ms.max(0)).unwrap_or(0),
            suppress_ap_push: self.suppress_ap_push,
            payload_tier,
            max_inline_bytes: u64::try_from(self.max_inline_bytes.max(0)).unwrap_or(16_384),
            max_events_per_sec: self.max_events_per_sec.and_then(|v| u64::try_from(v).ok()),
            max_bytes_per_sec: self.max_bytes_per_sec.and_then(|v| u64::try_from(v).ok()),
            created_at: self.created_at,
            expires_at: self.expires_at,
            cursor_seq: u64::try_from(self.cursor_seq.max(0)).unwrap_or(0),
        }
    }

    /// Whether this lease is currently active (not revoked and not expired).
    #[must_use]
    pub fn is_active(&self, now: DateTime<Utc>) -> bool {
        self.revoked_at.is_none() && self.expires_at > now
    }
}

/// Stored listener subscription row (`sync_subscription`).
#[derive(Debug, Clone)]
pub struct SubscriptionRow {
    pub peer_domain: String,
    pub base_url: String,
    pub conformance: String,
    pub lease_id: Option<String>,
    pub granted_scopes: Vec<String>,
    pub filter: SyncFilter,
    pub suppress_ap_push: bool,
    pub last_applied_seq: i64,
    pub lease_expires_at: Option<DateTime<Utc>>,
    pub last_synced_at: Option<DateTime<Utc>>,
    pub last_reconciled_at: Option<DateTime<Utc>>,
    pub status: String,
    pub last_error: Option<String>,
    pub updated_at: DateTime<Utc>,
}

/// Returns `(log_floor_seq, log_head_seq)` from `sync_meta` and `sync_event`.
pub async fn log_bounds(pool: &PgPool) -> Result<(u64, u64), sqlx::Error> {
    let floor: i64 = sqlx::query_scalar("SELECT log_floor_seq FROM sync_meta WHERE id = 1")
        .fetch_optional(pool)
        .await?
        .unwrap_or(0);
    let max_seq: Option<i64> = sqlx::query_scalar("SELECT MAX(seq) FROM sync_event")
        .fetch_one(pool)
        .await?;
    let floor_u64 = u64::try_from(floor.max(0)).unwrap_or(0);
    let head_u64 = max_seq
        .map_or(floor_u64, |s| u64::try_from(s.max(0)).unwrap_or(0))
        .max(floor_u64);
    Ok((floor_u64, head_u64))
}

/// Returns the current authoritative version of an entity, if tracked.
pub async fn entity_version(
    pool: &PgPool,
    entity_kind: EntityKind,
    entity_uri: &str,
) -> Result<Option<u64>, sqlx::Error> {
    let row: Option<i64> = sqlx::query_scalar(
        "SELECT version FROM sync_entity_version \
          WHERE entity_kind = $1 AND entity_uri = $2",
    )
    .bind(entity_kind.as_str())
    .bind(entity_uri)
    .fetch_optional(pool)
    .await?;
    Ok(row.map(|v| u64::try_from(v.max(0)).unwrap_or(0)))
}

/// Atomically bumps `sync_entity_version`, appends a `sync_event` row, and fires
/// `pg_notify('nodus_sync_events', seq)`.
#[allow(clippy::too_many_arguments)]
pub async fn record_event(
    pool: &PgPool,
    scope: SyncScope,
    op: SyncOp,
    entity_kind: EntityKind,
    entity_uri: &str,
    actor_uri: Option<&str>,
    origin_host: &str,
    payload: Value,
) -> Result<DeltaEvent, sqlx::Error> {
    let mut tx = pool.begin().await?;
    let tombstoned = op.is_removal();
    let version: i64 = sqlx::query_scalar(
        "INSERT INTO sync_entity_version \
             (entity_kind, entity_uri, actor_uri, origin_host, version, tombstoned, updated_at) \
         VALUES ($1, $2, $3, $4, 1, $5, now()) \
         ON CONFLICT (entity_kind, entity_uri) DO UPDATE SET \
             actor_uri = COALESCE(EXCLUDED.actor_uri, sync_entity_version.actor_uri), \
             origin_host = EXCLUDED.origin_host, \
             version = sync_entity_version.version + 1, \
             tombstoned = EXCLUDED.tombstoned, \
             updated_at = now() \
         RETURNING version",
    )
    .bind(entity_kind.as_str())
    .bind(entity_uri)
    .bind(actor_uri)
    .bind(origin_host)
    .bind(tombstoned)
    .fetch_one(&mut *tx)
    .await?;

    let (seq, occurred_at): (i64, DateTime<Utc>) = sqlx::query_as(
        "INSERT INTO sync_event \
             (scope, op, entity_kind, entity_uri, actor_uri, origin_host, version, payload) \
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8) \
         RETURNING seq, occurred_at",
    )
    .bind(scope.as_str())
    .bind(op.as_str())
    .bind(entity_kind.as_str())
    .bind(entity_uri)
    .bind(actor_uri)
    .bind(origin_host)
    .bind(version)
    .bind(Json(&payload))
    .fetch_one(&mut *tx)
    .await?;

    sqlx::query("SELECT pg_notify($1, $2)")
        .bind(SYNC_NOTIFY_CHANNEL)
        .bind(seq.to_string())
        .execute(&mut *tx)
        .await?;

    tx.commit().await?;

    Ok(DeltaEvent {
        seq: u64::try_from(seq.max(0)).unwrap_or(0),
        occurred_at,
        scope,
        op,
        entity_kind,
        entity_uri: entity_uri.to_owned(),
        actor_uri: actor_uri.map(str::to_owned),
        origin_host: origin_host.to_owned(),
        version: u64::try_from(version.max(0)).unwrap_or(0),
        payload,
        payload_ref: None,
        relay: None,
        idempotency_key: Some(format!(
            "{}:{}:{}:{}",
            origin_host.to_ascii_lowercase(),
            entity_kind.as_str(),
            entity_uri,
            version.max(0)
        )),
    })
}

/// Counts currently active (unrevoked, unexpired) leases owned by `peer_domain`.
pub async fn count_active_leases_for_peer(
    pool: &PgPool,
    peer_domain: &str,
) -> Result<usize, sqlx::Error> {
    let count: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM sync_lease \
          WHERE lower(peer_domain) = lower($1) \
            AND revoked_at IS NULL \
            AND expires_at > now()",
    )
    .bind(peer_domain)
    .fetch_one(pool)
    .await?;
    Ok(usize::try_from(count.max(0)).unwrap_or(0))
}

/// Inserts a new provider lease.
#[allow(clippy::too_many_arguments)]
pub async fn create_lease(
    pool: &PgPool,
    id: &str,
    peer_domain: &str,
    granted_scopes: &[SyncScope],
    filter: &SyncFilter,
    batch_window_ms: i32,
    suppress_ap_push: bool,
    payload_tier: PayloadTier,
    max_inline_bytes: i32,
    max_events_per_sec: Option<i32>,
    max_bytes_per_sec: Option<i32>,
    cursor_seq: u64,
    expires_at: DateTime<Utc>,
) -> Result<LeaseRow, sqlx::Error> {
    let scope_names: Vec<String> = granted_scopes
        .iter()
        .map(|s| s.as_str().to_owned())
        .collect();
    let cursor_i64 = i64::try_from(cursor_seq).unwrap_or(i64::MAX);
    let row = sqlx::query_as::<_, LeaseTuple>(
        "INSERT INTO sync_lease \
             (id, peer_domain, granted_scopes, filter, batch_window_ms, suppress_ap_push, \
              payload_tier, max_inline_bytes, max_events_per_sec, max_bytes_per_sec, \
              cursor_seq, expires_at) \
         VALUES ($1, lower($2), $3, $4, $5, $6, $7, $8, $9, $10, $11, $12) \
         RETURNING id, peer_domain, granted_scopes, filter, batch_window_ms, suppress_ap_push, \
                   payload_tier, max_inline_bytes, max_events_per_sec, max_bytes_per_sec, \
                   cursor_seq, created_at, expires_at, revoked_at",
    )
    .bind(id)
    .bind(peer_domain)
    .bind(&scope_names)
    .bind(Json(filter.clone()))
    .bind(batch_window_ms)
    .bind(suppress_ap_push)
    .bind(payload_tier.as_str())
    .bind(max_inline_bytes)
    .bind(max_events_per_sec)
    .bind(max_bytes_per_sec)
    .bind(cursor_i64)
    .bind(expires_at)
    .fetch_one(pool)
    .await?;
    Ok(lease_from_tuple(row))
}

/// Fetches a provider lease by id.
pub async fn get_lease(pool: &PgPool, lease_id: &str) -> Result<Option<LeaseRow>, sqlx::Error> {
    let row = sqlx::query_as::<_, LeaseTuple>(
        "SELECT id, peer_domain, granted_scopes, filter, batch_window_ms, suppress_ap_push, \
                payload_tier, max_inline_bytes, max_events_per_sec, max_bytes_per_sec, \
                cursor_seq, created_at, expires_at, revoked_at \
           FROM sync_lease \
          WHERE id = $1",
    )
    .bind(lease_id)
    .fetch_optional(pool)
    .await?;
    Ok(row.map(lease_from_tuple))
}

/// Updates mutable fields of a lease owned by `peer_domain`.
#[allow(clippy::too_many_arguments)]
pub async fn patch_lease(
    pool: &PgPool,
    lease_id: &str,
    peer_domain: &str,
    granted_scopes: Option<&[SyncScope]>,
    filter: Option<&SyncFilter>,
    batch_window_ms: Option<i32>,
    suppress_ap_push: Option<bool>,
    payload_tier: Option<PayloadTier>,
    max_inline_bytes: Option<i32>,
    max_events_per_sec: Option<i32>,
    max_bytes_per_sec: Option<i32>,
    expires_at: Option<DateTime<Utc>>,
) -> Result<Option<LeaseRow>, sqlx::Error> {
    let scopes_arg: Option<Vec<String>> =
        granted_scopes.map(|s| s.iter().map(|v| v.as_str().to_owned()).collect());
    let filter_arg: Option<Json<SyncFilter>> = filter.cloned().map(Json);
    let tier_arg: Option<&str> = payload_tier.map(PayloadTier::as_str);
    let row = sqlx::query_as::<_, LeaseTuple>(
        "UPDATE sync_lease SET \
             granted_scopes = COALESCE($3, granted_scopes), \
             filter = COALESCE($4, filter), \
             batch_window_ms = COALESCE($5, batch_window_ms), \
             suppress_ap_push = COALESCE($6, suppress_ap_push), \
             payload_tier = COALESCE($7, payload_tier), \
             max_inline_bytes = COALESCE($8, max_inline_bytes), \
             max_events_per_sec = COALESCE($9, max_events_per_sec), \
             max_bytes_per_sec = COALESCE($10, max_bytes_per_sec), \
             expires_at = COALESCE($11, expires_at) \
          WHERE id = $1 AND lower(peer_domain) = lower($2) AND revoked_at IS NULL \
          RETURNING id, peer_domain, granted_scopes, filter, batch_window_ms, suppress_ap_push, \
                    payload_tier, max_inline_bytes, max_events_per_sec, max_bytes_per_sec, \
                    cursor_seq, created_at, expires_at, revoked_at",
    )
    .bind(lease_id)
    .bind(peer_domain)
    .bind(scopes_arg)
    .bind(filter_arg)
    .bind(batch_window_ms)
    .bind(suppress_ap_push)
    .bind(tier_arg)
    .bind(max_inline_bytes)
    .bind(max_events_per_sec)
    .bind(max_bytes_per_sec)
    .bind(expires_at)
    .fetch_optional(pool)
    .await?;
    Ok(row.map(lease_from_tuple))
}

/// Marks a lease revoked if owned by `peer_domain`. Returns `true` when revoked.
pub async fn revoke_lease(
    pool: &PgPool,
    lease_id: &str,
    peer_domain: &str,
) -> Result<bool, sqlx::Error> {
    let affected = sqlx::query(
        "UPDATE sync_lease SET revoked_at = now() \
          WHERE id = $1 AND lower(peer_domain) = lower($2) AND revoked_at IS NULL",
    )
    .bind(lease_id)
    .bind(peer_domain)
    .execute(pool)
    .await?
    .rows_affected();
    Ok(affected > 0)
}

/// Advances a lease's last-acknowledged cursor monotonically.
pub async fn touch_lease_cursor(
    pool: &PgPool,
    lease_id: &str,
    cursor_seq: u64,
) -> Result<(), sqlx::Error> {
    let cursor_i64 = i64::try_from(cursor_seq).unwrap_or(i64::MAX);
    sqlx::query(
        "UPDATE sync_lease SET cursor_seq = GREATEST(cursor_seq, $2) \
          WHERE id = $1",
    )
    .bind(lease_id)
    .bind(cursor_i64)
    .execute(pool)
    .await?;
    Ok(())
}

/// Reads raw `sync_event` rows strictly after `after_seq` (optionally up to `up_to_seq`).
pub async fn events_after(
    pool: &PgPool,
    after_seq: u64,
    up_to_seq: Option<u64>,
    limit: i64,
) -> Result<Vec<DeltaEvent>, sqlx::Error> {
    let after_i64 = i64::try_from(after_seq).unwrap_or(i64::MAX);
    let upper_i64 = up_to_seq.map(|v| i64::try_from(v).unwrap_or(i64::MAX));
    let rows = sqlx::query_as::<
        _,
        (
            i64,
            DateTime<Utc>,
            String,
            String,
            String,
            String,
            Option<String>,
            String,
            i64,
            Json<Value>,
        ),
    >(
        "SELECT seq, occurred_at, scope, op, entity_kind, entity_uri, actor_uri, \
                origin_host, version, payload \
           FROM sync_event \
          WHERE seq > $1 AND ($2::bigint IS NULL OR seq <= $2) \
          ORDER BY seq ASC \
          LIMIT $3",
    )
    .bind(after_i64)
    .bind(upper_i64)
    .bind(limit.clamp(1, 1000))
    .fetch_all(pool)
    .await?;

    let mut out = Vec::with_capacity(rows.len());
    for (seq, occurred_at, scope, op, kind, uri, actor_uri, origin_host, version, payload) in rows {
        let Some(scope) = SyncScope::parse_str(&scope) else {
            continue;
        };
        let Some(op) = SyncOp::parse_str(&op) else {
            continue;
        };
        let Some(entity_kind) = EntityKind::parse_str(&kind) else {
            continue;
        };
        out.push(DeltaEvent {
            seq: u64::try_from(seq.max(0)).unwrap_or(0),
            occurred_at,
            scope,
            op,
            entity_kind,
            entity_uri: uri.clone(),
            actor_uri,
            origin_host: origin_host.clone(),
            version: u64::try_from(version.max(0)).unwrap_or(0),
            payload: payload.0,
            payload_ref: None,
            relay: None,
            idempotency_key: Some(format!(
                "{}:{}:{}:{}",
                origin_host.to_ascii_lowercase(),
                entity_kind.as_str(),
                uri,
                version.max(0)
            )),
        });
    }
    Ok(out)
}

/// Fetches an inclusive sequence range `[from_seq, to_seq]` filtered for one lease,
/// used by selective NACK retransmission and credit-resume catch-up.
pub async fn fetch_events_range<S: std::hash::BuildHasher>(
    pool: &PgPool,
    scopes: &HashSet<SyncScope, S>,
    filter: &SyncFilter,
    publisher_host: &str,
    from_seq: u64,
    to_seq: u64,
    limit: i64,
) -> Result<Vec<DeltaEvent>, sqlx::Error> {
    if from_seq > to_seq {
        return Ok(Vec::new());
    }
    let after = from_seq.saturating_sub(1);
    let raw = events_after(pool, after, Some(to_seq), limit).await?;
    Ok(raw
        .into_iter()
        .filter(|ev| scopes.contains(&ev.scope) && filter.matches_event(ev, publisher_host))
        .collect())
}

/// Returns lowercased peer domains with an active `suppress_ap_push = true` lease covering
/// `scope` (and `actor_uri` when the lease is in `watch` mode).
pub async fn suppressed_ap_hosts(
    pool: &PgPool,
    scope: SyncScope,
    actor_uri: Option<&str>,
) -> Result<HashSet<String>, sqlx::Error> {
    let rows: Vec<(String, Json<SyncFilter>)> = sqlx::query_as(
        "SELECT peer_domain, filter FROM sync_lease \
          WHERE revoked_at IS NULL \
            AND expires_at > now() \
            AND suppress_ap_push = true \
            AND $1 = ANY(granted_scopes)",
    )
    .bind(scope.as_str())
    .fetch_all(pool)
    .await?;

    let mut suppressed = HashSet::new();
    for (domain, Json(filter)) in rows {
        let covered = match filter.mode {
            FilterMode::InstancePublic => true,
            FilterMode::Watch => actor_uri.is_some_and(|uri| filter.actors.contains(uri)),
        };
        if covered {
            suppressed.insert(domain.to_ascii_lowercase());
        }
    }
    Ok(suppressed)
}

/// Compacts `sync_event` rows older than `retention_secs`, atomically advancing
/// `sync_meta.log_floor_seq`, and deletes leases expired or revoked over 24 hours ago.
///
/// Returns `(events_deleted, leases_deleted, new_log_floor_seq)`.
pub async fn compact_expired(
    pool: &PgPool,
    retention_secs: i64,
) -> Result<(u64, u64, u64), sqlx::Error> {
    let mut tx = pool.begin().await?;
    let max_deleted: Option<i64> = sqlx::query_scalar(
        "WITH doomed AS ( \
             SELECT seq FROM sync_event \
              WHERE occurred_at < now() - make_interval(secs => $1::double precision) \
         ) \
         SELECT MAX(seq) FROM doomed",
    )
    .bind(retention_secs.max(60))
    .fetch_one(&mut *tx)
    .await?;

    let events_deleted = if let Some(cutoff_seq) = max_deleted {
        let deleted = sqlx::query("DELETE FROM sync_event WHERE seq <= $1")
            .bind(cutoff_seq)
            .execute(&mut *tx)
            .await?
            .rows_affected();
        sqlx::query(
            "UPDATE sync_meta \
                SET log_floor_seq = GREATEST(log_floor_seq, $1), updated_at = now() \
              WHERE id = 1",
        )
        .bind(cutoff_seq)
        .execute(&mut *tx)
        .await?;
        deleted
    } else {
        0
    };

    let leases_deleted = sqlx::query(
        "DELETE FROM sync_lease \
          WHERE (revoked_at IS NOT NULL AND revoked_at < now() - interval '24 hours') \
             OR expires_at < now() - interval '24 hours'",
    )
    .execute(&mut *tx)
    .await?
    .rows_affected();

    let new_floor: i64 = sqlx::query_scalar("SELECT log_floor_seq FROM sync_meta WHERE id = 1")
        .fetch_optional(&mut *tx)
        .await?
        .unwrap_or(0);

    tx.commit().await?;
    Ok((
        events_deleted,
        leases_deleted,
        u64::try_from(new_floor.max(0)).unwrap_or(0),
    ))
}

/// Returns one public-only snapshot page for the requested scope.
///
/// Only public, non-deleted entities are ever emitted.
#[allow(clippy::too_many_lines)]
pub async fn snapshot_page(
    pool: &PgPool,
    scope: SyncScope,
    filter: &SyncFilter,
    publisher_host: &str,
    cursor: Option<&str>,
    limit: i64,
) -> Result<(Vec<Value>, Option<String>), sqlx::Error> {
    let page_size = limit.clamp(1, 200);
    let fetch_limit = page_size + 1;
    let after = cursor.unwrap_or("");
    let origin_only = filter.origin_only;
    let actors_filter: Option<Vec<String>> = match filter.mode {
        FilterMode::InstancePublic => None,
        FilterMode::Watch => Some(filter.actors.iter().cloned().collect()),
    };

    match scope {
        SyncScope::Statuses | SyncScope::PublicTimeline | SyncScope::Interactions => {
            let rows = sqlx::query_as::<_, StatusSnapshotRow>(
                "SELECT s.id, COALESCE(s.uri, $1 || '/statuses/' || s.id) AS entity_uri, \
                        COALESCE(a.uri, $1 || '/users/' || a.username) AS actor_uri, \
                        COALESCE(a.domain::text, $2) AS origin_host, \
                        a.username::text AS username, a.display_name, \
                        s.content, s.content_html, s.spoiler_text, s.sensitive, \
                        s.language, s.created_at, s.edited_at, \
                        COALESCE(ev.version, 1) AS version, \
                        s.favourites_count, s.reblogs_count, s.replies_count \
                   FROM status s \
                   JOIN account a ON a.id = s.account_id \
                   LEFT JOIN feed_group fg ON fg.id = s.group_id \
                   LEFT JOIN sync_entity_version ev \
                          ON ev.entity_kind = 'status' \
                         AND ev.entity_uri = COALESCE(s.uri, $1 || '/statuses/' || s.id) \
                  WHERE s.visibility = 'public' \
                    AND s.deleted_at IS NULL \
                    AND a.suspended_at IS NULL \
                    AND (s.group_id IS NULL OR fg.visibility = 'public') \
                    AND ($3::bool = false OR s.local = true) \
                    AND ($4::text[] IS NULL OR COALESCE(a.uri, $1 || '/users/' || a.username) = ANY($4)) \
                    AND s.id > $5 \
                  ORDER BY s.id ASC \
                  LIMIT $6",
            )
            .bind(format!("https://{publisher_host}"))
            .bind(publisher_host)
            .bind(origin_only)
            .bind(actors_filter.as_deref())
            .bind(after)
            .bind(fetch_limit)
            .fetch_all(pool)
            .await?;

            let has_more = i64::try_from(rows.len()).unwrap_or(0) > page_size;
            let trimmed: Vec<StatusSnapshotRow> = rows
                .into_iter()
                .take(usize::try_from(page_size).unwrap_or(100))
                .collect();
            let next_cursor = if has_more {
                trimmed.last().map(|r| r.id.clone())
            } else {
                None
            };
            let items = trimmed.iter().map(status_snapshot_json).collect();
            Ok((items, next_cursor))
        }
        SyncScope::Profiles => {
            let rows = sqlx::query_as::<_, AccountSnapshotRow>(
                "SELECT a.id, COALESCE(a.uri, $1 || '/users/' || a.username) AS entity_uri, \
                        COALESCE(a.domain::text, $2) AS origin_host, \
                        a.username::text AS username, a.display_name, a.note, \
                        a.avatar_url, a.header_url, a.locked, a.bot, a.created_at, \
                        COALESCE(ev.version, 1) AS version \
                   FROM account a \
                   LEFT JOIN sync_entity_version ev \
                          ON ev.entity_kind = 'account' \
                         AND ev.entity_uri = COALESCE(a.uri, $1 || '/users/' || a.username) \
                  WHERE a.suspended_at IS NULL \
                    AND ($3::bool = false OR a.local = true) \
                    AND ($4::text[] IS NULL OR COALESCE(a.uri, $1 || '/users/' || a.username) = ANY($4)) \
                    AND a.id > $5 \
                  ORDER BY a.id ASC \
                  LIMIT $6",
            )
            .bind(format!("https://{publisher_host}"))
            .bind(publisher_host)
            .bind(origin_only)
            .bind(actors_filter.as_deref())
            .bind(after)
            .bind(fetch_limit)
            .fetch_all(pool)
            .await?;

            let has_more = i64::try_from(rows.len()).unwrap_or(0) > page_size;
            let trimmed: Vec<AccountSnapshotRow> = rows
                .into_iter()
                .take(usize::try_from(page_size).unwrap_or(100))
                .collect();
            let next_cursor = if has_more {
                trimmed.last().map(|r| r.id.clone())
            } else {
                None
            };
            let items = trimmed.iter().map(account_snapshot_json).collect();
            Ok((items, next_cursor))
        }
        SyncScope::Emojis => {
            let rows: Vec<(String, String, String, Option<String>)> = sqlx::query_as(
                "SELECT shortcode, host, url, category \
                   FROM custom_emoji \
                  WHERE ($1::bool = false OR host = '' OR lower(host) = lower($2)) \
                    AND (shortcode || '@' || host) > $3 \
                  ORDER BY shortcode ASC, host ASC \
                  LIMIT $4",
            )
            .bind(origin_only)
            .bind(publisher_host)
            .bind(after)
            .bind(fetch_limit)
            .fetch_all(pool)
            .await?;

            let has_more = i64::try_from(rows.len()).unwrap_or(0) > page_size;
            let trimmed: Vec<(String, String, String, Option<String>)> = rows
                .into_iter()
                .take(usize::try_from(page_size).unwrap_or(100))
                .collect();
            let next_cursor = if has_more {
                trimmed.last().map(|(s, h, _, _)| format!("{s}@{h}"))
            } else {
                None
            };
            let items = trimmed
                .into_iter()
                .map(|(shortcode, host, url, category)| {
                    json!({
                        "entity_kind": "emoji",
                        "entity_uri": format!("emoji://{publisher_host}/{shortcode}@{host}"),
                        "origin_host": if host.is_empty() { publisher_host.to_owned() } else { host },
                        "shortcode": shortcode,
                        "url": url,
                        "category": category,
                        "version": 1,
                    })
                })
                .collect();
            Ok((items, next_cursor))
        }
        SyncScope::Groups => {
            let rows: Vec<(String, String, String, String, DateTime<Utc>)> = sqlx::query_as(
                "SELECT id, slug, name, description, updated_at \
                   FROM feed_group \
                  WHERE visibility = 'public' AND id > $1 \
                  ORDER BY id ASC \
                  LIMIT $2",
            )
            .bind(after)
            .bind(fetch_limit)
            .fetch_all(pool)
            .await?;

            let has_more = i64::try_from(rows.len()).unwrap_or(0) > page_size;
            let trimmed: Vec<(String, String, String, String, DateTime<Utc>)> = rows
                .into_iter()
                .take(usize::try_from(page_size).unwrap_or(100))
                .collect();
            let next_cursor = if has_more {
                trimmed.last().map(|(id, _, _, _, _)| id.clone())
            } else {
                None
            };
            let items = trimmed
                .into_iter()
                .map(|(id, slug, name, description, updated_at)| {
                    json!({
                        "entity_kind": "group",
                        "entity_uri": format!("https://{publisher_host}/groups/{slug}"),
                        "origin_host": publisher_host,
                        "id": id,
                        "slug": slug,
                        "name": name,
                        "description": description,
                        "updated_at": updated_at,
                        "version": 1,
                    })
                })
                .collect();
            Ok((items, next_cursor))
        }
        SyncScope::Libraries => {
            let rows: Vec<(String, String, String, String, String, DateTime<Utc>)> =
                sqlx::query_as(
                    "SELECT id, slug, name, summary, format, updated_at \
                       FROM library \
                      WHERE visibility = 'public' AND id > $1 \
                      ORDER BY id ASC \
                      LIMIT $2",
                )
                .bind(after)
                .bind(fetch_limit)
                .fetch_all(pool)
                .await?;

            let has_more = i64::try_from(rows.len()).unwrap_or(0) > page_size;
            let trimmed: Vec<(String, String, String, String, String, DateTime<Utc>)> = rows
                .into_iter()
                .take(usize::try_from(page_size).unwrap_or(100))
                .collect();
            let next_cursor = if has_more {
                trimmed.last().map(|(id, _, _, _, _, _)| id.clone())
            } else {
                None
            };
            let items = trimmed
                .into_iter()
                .map(|(id, slug, name, summary, format, updated_at)| {
                    json!({
                        "entity_kind": "library",
                        "entity_uri": format!("https://{publisher_host}/libraries/{id}"),
                        "origin_host": publisher_host,
                        "id": id,
                        "slug": slug,
                        "name": name,
                        "summary": summary,
                        "format": format,
                        "updated_at": updated_at,
                        "version": 1,
                    })
                })
                .collect();
            Ok((items, next_cursor))
        }
        SyncScope::Deletes | SyncScope::Threads | SyncScope::Graphs => Ok((Vec::new(), None)),
    }
}

/// Returns lightweight `(entity_kind, entity_uri, version)` inventory for reconciliation.
///
/// Includes live public rows with default version `1` when not yet tracked in
/// `sync_entity_version`, so pre-existing records participate in Level 1 dedup.
pub async fn reconcile_inventory(
    pool: &PgPool,
    scope: SyncScope,
    filter: &SyncFilter,
    publisher_host: &str,
) -> Result<Vec<InventoryEntry>, sqlx::Error> {
    let base_url = format!("https://{publisher_host}");
    let origin_only = filter.origin_only;
    let actors_filter: Option<Vec<String>> = match filter.mode {
        FilterMode::InstancePublic => None,
        FilterMode::Watch => Some(filter.actors.iter().cloned().collect()),
    };

    let mut entries = Vec::new();
    match scope {
        SyncScope::Statuses | SyncScope::PublicTimeline | SyncScope::Interactions => {
            let rows: Vec<(String, i64)> = sqlx::query_as(
                "SELECT COALESCE(s.uri, $1 || '/statuses/' || s.id) AS entity_uri, \
                        COALESCE(ev.version, 1) AS version \
                   FROM status s \
                   JOIN account a ON a.id = s.account_id \
                   LEFT JOIN feed_group fg ON fg.id = s.group_id \
                   LEFT JOIN sync_entity_version ev \
                          ON ev.entity_kind = 'status' \
                         AND ev.entity_uri = COALESCE(s.uri, $1 || '/statuses/' || s.id) \
                  WHERE s.visibility = 'public' \
                    AND s.deleted_at IS NULL \
                    AND a.suspended_at IS NULL \
                    AND (s.group_id IS NULL OR fg.visibility = 'public') \
                    AND ($2::bool = false OR s.local = true) \
                    AND ($3::text[] IS NULL OR COALESCE(a.uri, $1 || '/users/' || a.username) = ANY($3)) \
                  ORDER BY entity_uri ASC",
            )
            .bind(&base_url)
            .bind(origin_only)
            .bind(actors_filter.as_deref())
            .fetch_all(pool)
            .await?;
            for (entity_uri, version) in rows {
                entries.push(InventoryEntry {
                    entity_kind: EntityKind::Status,
                    entity_uri,
                    version: u64::try_from(version.max(1)).unwrap_or(1),
                });
            }
        }
        SyncScope::Profiles => {
            let rows: Vec<(String, i64)> = sqlx::query_as(
                "SELECT COALESCE(a.uri, $1 || '/users/' || a.username) AS entity_uri, \
                        COALESCE(ev.version, 1) AS version \
                   FROM account a \
                   LEFT JOIN sync_entity_version ev \
                          ON ev.entity_kind = 'account' \
                         AND ev.entity_uri = COALESCE(a.uri, $1 || '/users/' || a.username) \
                  WHERE a.suspended_at IS NULL \
                    AND ($2::bool = false OR a.local = true) \
                    AND ($3::text[] IS NULL OR COALESCE(a.uri, $1 || '/users/' || a.username) = ANY($3)) \
                  ORDER BY entity_uri ASC",
            )
            .bind(&base_url)
            .bind(origin_only)
            .bind(actors_filter.as_deref())
            .fetch_all(pool)
            .await?;
            for (entity_uri, version) in rows {
                entries.push(InventoryEntry {
                    entity_kind: EntityKind::Account,
                    entity_uri,
                    version: u64::try_from(version.max(1)).unwrap_or(1),
                });
            }
        }
        _ => {
            let rows: Vec<(String, String, i64)> = sqlx::query_as(
                "SELECT entity_kind, entity_uri, version \
                   FROM sync_entity_version \
                  WHERE entity_kind = $1 \
                    AND tombstoned = false \
                    AND ($2::bool = false OR lower(origin_host) = lower($3)) \
                    AND ($4::text[] IS NULL OR actor_uri = ANY($4)) \
                  ORDER BY entity_uri ASC",
            )
            .bind(scope.entity_kind().as_str())
            .bind(origin_only)
            .bind(publisher_host)
            .bind(actors_filter.as_deref())
            .fetch_all(pool)
            .await?;
            for (kind, entity_uri, version) in rows {
                if let Some(entity_kind) = EntityKind::parse_str(&kind) {
                    entries.push(InventoryEntry {
                        entity_kind,
                        entity_uri,
                        version: u64::try_from(version.max(1)).unwrap_or(1),
                    });
                }
            }
        }
    }
    Ok(entries)
}

/// Level 1 1-RTT version-vector check: classifies peer items into unchanged, changed,
/// deleted, or missing without transferring payloads.
pub async fn reconcile_check(
    pool: &PgPool,
    items: &[ReconcileCheckItem],
    publisher_host: &str,
) -> Result<ReconcileCheckResponse, sqlx::Error> {
    let (_, head_seq) = log_bounds(pool).await?;
    let mut resp = ReconcileCheckResponse {
        reconcile_seq: head_seq,
        ..ReconcileCheckResponse::default()
    };
    let base_url = format!("https://{publisher_host}");

    for item in items {
        let tracked: Option<(i64, bool)> = sqlx::query_as(
            "SELECT version, tombstoned FROM sync_entity_version \
              WHERE entity_kind = $1 AND entity_uri = $2",
        )
        .bind(item.entity_kind.as_str())
        .bind(&item.entity_uri)
        .fetch_optional(pool)
        .await?;

        let item_ref = FetchItemRef {
            entity_kind: item.entity_kind,
            entity_uri: item.entity_uri.clone(),
        };

        if let Some((version_i64, tombstoned)) = tracked {
            let current = u64::try_from(version_i64.max(1)).unwrap_or(1);
            if tombstoned {
                resp.deleted.push(item_ref);
            } else if current == item.version {
                resp.unchanged.push(item_ref);
            } else {
                resp.changed.push(InventoryEntry {
                    entity_kind: item.entity_kind,
                    entity_uri: item.entity_uri.clone(),
                    version: current,
                });
            }
            continue;
        }

        // Fall back to checking live public rows for pre-migration records.
        let live_exists = match item.entity_kind {
            EntityKind::Status => {
                sqlx::query_scalar::<_, bool>(
                    "SELECT EXISTS( \
                         SELECT 1 FROM status s \
                         JOIN account a ON a.id = s.account_id \
                         LEFT JOIN feed_group fg ON fg.id = s.group_id \
                        WHERE COALESCE(s.uri, $1 || '/statuses/' || s.id) = $2 \
                          AND s.visibility = 'public' \
                          AND s.deleted_at IS NULL \
                          AND a.suspended_at IS NULL \
                          AND (s.group_id IS NULL OR fg.visibility = 'public') \
                     )",
                )
                .bind(&base_url)
                .bind(&item.entity_uri)
                .fetch_one(pool)
                .await?
            }
            EntityKind::Account => {
                sqlx::query_scalar::<_, bool>(
                    "SELECT EXISTS( \
                         SELECT 1 FROM account a \
                        WHERE COALESCE(a.uri, $1 || '/users/' || a.username) = $2 \
                          AND a.suspended_at IS NULL \
                     )",
                )
                .bind(&base_url)
                .bind(&item.entity_uri)
                .fetch_one(pool)
                .await?
            }
            _ => false,
        };

        if live_exists {
            if item.version == 1 {
                resp.unchanged.push(item_ref);
            } else {
                resp.changed.push(InventoryEntry {
                    entity_kind: item.entity_kind,
                    entity_uri: item.entity_uri.clone(),
                    version: 1,
                });
            }
        } else {
            resp.missing.push(item_ref);
        }
    }

    Ok(resp)
}

/// Hydrates requested public entities or tombstones for `POST /fetch`.
#[allow(clippy::too_many_lines)]
pub async fn fetch_entities(
    pool: &PgPool,
    items: &[FetchItemRef],
    publisher_host: &str,
) -> Result<FetchResponse, sqlx::Error> {
    let (_, head_seq) = log_bounds(pool).await?;
    let base_url = format!("https://{publisher_host}");
    let mut entities = Vec::new();
    let mut missing = Vec::new();

    for item in items {
        let tracked: Option<(i64, bool, Option<String>, String)> = sqlx::query_as(
            "SELECT version, tombstoned, actor_uri, origin_host \
               FROM sync_entity_version \
              WHERE entity_kind = $1 AND entity_uri = $2",
        )
        .bind(item.entity_kind.as_str())
        .bind(&item.entity_uri)
        .fetch_optional(pool)
        .await?;

        if let Some((version_i64, true, actor_uri, origin_host)) = tracked {
            entities.push(FetchEntity {
                entity_kind: item.entity_kind,
                entity_uri: item.entity_uri.clone(),
                actor_uri,
                origin_host,
                version: u64::try_from(version_i64.max(1)).unwrap_or(1),
                tombstoned: true,
                payload: Value::Null,
            });
            continue;
        }

        match item.entity_kind {
            EntityKind::Status => {
                let row = sqlx::query_as::<_, StatusSnapshotRow>(
                    "SELECT s.id, COALESCE(s.uri, $1 || '/statuses/' || s.id) AS entity_uri, \
                            COALESCE(a.uri, $1 || '/users/' || a.username) AS actor_uri, \
                            COALESCE(a.domain::text, $2) AS origin_host, \
                            a.username::text AS username, a.display_name, \
                            s.content, s.content_html, s.spoiler_text, s.sensitive, \
                            s.language, s.created_at, s.edited_at, \
                            COALESCE(ev.version, 1) AS version, \
                            s.favourites_count, s.reblogs_count, s.replies_count \
                       FROM status s \
                       JOIN account a ON a.id = s.account_id \
                       LEFT JOIN feed_group fg ON fg.id = s.group_id \
                       LEFT JOIN sync_entity_version ev \
                              ON ev.entity_kind = 'status' \
                             AND ev.entity_uri = COALESCE(s.uri, $1 || '/statuses/' || s.id) \
                      WHERE COALESCE(s.uri, $1 || '/statuses/' || s.id) = $3 \
                        AND s.visibility = 'public' \
                        AND s.deleted_at IS NULL \
                        AND a.suspended_at IS NULL \
                        AND (s.group_id IS NULL OR fg.visibility = 'public') \
                      LIMIT 1",
                )
                .bind(&base_url)
                .bind(publisher_host)
                .bind(&item.entity_uri)
                .fetch_optional(pool)
                .await?;
                if let Some(row) = row {
                    entities.push(FetchEntity {
                        entity_kind: EntityKind::Status,
                        entity_uri: row.entity_uri.clone(),
                        actor_uri: Some(row.actor_uri.clone()),
                        origin_host: row.origin_host.clone(),
                        version: u64::try_from(row.version.max(1)).unwrap_or(1),
                        tombstoned: false,
                        payload: status_snapshot_json(&row),
                    });
                } else {
                    missing.push(item.clone());
                }
            }
            EntityKind::Account => {
                let row = sqlx::query_as::<_, AccountSnapshotRow>(
                    "SELECT a.id, COALESCE(a.uri, $1 || '/users/' || a.username) AS entity_uri, \
                            COALESCE(a.domain::text, $2) AS origin_host, \
                            a.username::text AS username, a.display_name, a.note, \
                            a.avatar_url, a.header_url, a.locked, a.bot, a.created_at, \
                            COALESCE(ev.version, 1) AS version \
                       FROM account a \
                       LEFT JOIN sync_entity_version ev \
                              ON ev.entity_kind = 'account' \
                             AND ev.entity_uri = COALESCE(a.uri, $1 || '/users/' || a.username) \
                      WHERE COALESCE(a.uri, $1 || '/users/' || a.username) = $3 \
                        AND a.suspended_at IS NULL \
                      LIMIT 1",
                )
                .bind(&base_url)
                .bind(publisher_host)
                .bind(&item.entity_uri)
                .fetch_optional(pool)
                .await?;
                if let Some(row) = row {
                    entities.push(FetchEntity {
                        entity_kind: EntityKind::Account,
                        entity_uri: row.entity_uri.clone(),
                        actor_uri: Some(row.entity_uri.clone()),
                        origin_host: row.origin_host.clone(),
                        version: u64::try_from(row.version.max(1)).unwrap_or(1),
                        tombstoned: false,
                        payload: account_snapshot_json(&row),
                    });
                } else {
                    missing.push(item.clone());
                }
            }
            _ => missing.push(item.clone()),
        }
    }

    Ok(FetchResponse {
        reconcile_seq: head_seq,
        entities,
        missing,
    })
}

/// Lists all active listener subscriptions (`status != 'disabled'`).
pub async fn list_active_subscriptions(pool: &PgPool) -> Result<Vec<SubscriptionRow>, sqlx::Error> {
    let rows = sqlx::query_as::<_, SubscriptionTuple>(
        "SELECT peer_domain, base_url, conformance, lease_id, granted_scopes, filter, \
                suppress_ap_push, last_applied_seq, lease_expires_at, last_synced_at, \
                last_reconciled_at, status, last_error, updated_at \
           FROM sync_subscription \
          WHERE status <> 'disabled' \
          ORDER BY peer_domain ASC",
    )
    .fetch_all(pool)
    .await?;
    Ok(rows.into_iter().map(subscription_from_tuple).collect())
}

/// Inserts or ensures a listener peer subscription row exists.
pub async fn upsert_subscription(
    pool: &PgPool,
    peer_domain: &str,
    base_url: &str,
    filter: &SyncFilter,
    suppress_ap_push: bool,
) -> Result<(), sqlx::Error> {
    sqlx::query(
        "INSERT INTO sync_subscription (peer_domain, base_url, filter, suppress_ap_push, status) \
         VALUES (lower($1), $2, $3, $4, 'active') \
         ON CONFLICT (peer_domain) DO UPDATE SET \
             base_url = EXCLUDED.base_url, \
             updated_at = now()",
    )
    .bind(peer_domain)
    .bind(base_url)
    .bind(Json(filter.clone()))
    .bind(suppress_ap_push)
    .execute(pool)
    .await?;
    Ok(())
}

/// Persists lease metadata and durable sequence cursor after a sync or renewal.
#[allow(clippy::too_many_arguments)]
pub async fn update_subscription_progress(
    pool: &PgPool,
    peer_domain: &str,
    conformance: &str,
    lease_id: Option<&str>,
    granted_scopes: &[SyncScope],
    lease_expires_at: Option<DateTime<Utc>>,
    last_applied_seq: u64,
    reconciled: bool,
) -> Result<(), sqlx::Error> {
    let scopes: Vec<String> = granted_scopes
        .iter()
        .map(|s| s.as_str().to_owned())
        .collect();
    let seq_i64 = i64::try_from(last_applied_seq).unwrap_or(i64::MAX);
    sqlx::query(
        "UPDATE sync_subscription SET \
             conformance = $2, \
             lease_id = $3, \
             granted_scopes = $4, \
             lease_expires_at = $5, \
             last_applied_seq = GREATEST(last_applied_seq, $6), \
             last_synced_at = now(), \
             last_reconciled_at = CASE WHEN $7 THEN now() ELSE last_reconciled_at END, \
             status = 'active', \
             last_error = NULL, \
             updated_at = now() \
          WHERE lower(peer_domain) = lower($1)",
    )
    .bind(peer_domain)
    .bind(conformance)
    .bind(lease_id)
    .bind(&scopes)
    .bind(lease_expires_at)
    .bind(seq_i64)
    .bind(reconciled)
    .execute(pool)
    .await?;
    Ok(())
}

/// Records the latest sync error for operator visibility.
pub async fn update_subscription_error(
    pool: &PgPool,
    peer_domain: &str,
    error: &str,
) -> Result<(), sqlx::Error> {
    sqlx::query(
        "UPDATE sync_subscription SET last_error = $2, updated_at = now() \
          WHERE lower(peer_domain) = lower($1)",
    )
    .bind(peer_domain)
    .bind(error)
    .execute(pool)
    .await?;
    Ok(())
}

/// Returns local listener inventory of non-tombstoned remote entities for `peer_domain`.
pub async fn remote_inventory_for_peer(
    pool: &PgPool,
    peer_domain: &str,
    entity_kind: EntityKind,
) -> Result<Vec<InventoryEntry>, sqlx::Error> {
    let rows: Vec<(String, i64)> = sqlx::query_as(
        "SELECT entity_uri, version FROM sync_remote_version \
          WHERE lower(peer_domain) = lower($1) \
            AND entity_kind = $2 \
            AND tombstoned = false \
          ORDER BY entity_uri ASC",
    )
    .bind(peer_domain)
    .bind(entity_kind.as_str())
    .fetch_all(pool)
    .await?;
    Ok(rows
        .into_iter()
        .map(|(entity_uri, version)| InventoryEntry {
            entity_kind,
            entity_uri,
            version: u64::try_from(version.max(1)).unwrap_or(1),
        })
        .collect())
}

/// Returns `true` when we already hold a newer-or-equal synced version for this remote entity.
///
/// Used on inbound `ActivityPub` delivery (`_nodus_sync_version`) to prevent AP from
/// overwriting newer Nodus Sync state.
pub async fn is_remote_version_stale(
    pool: &PgPool,
    entity_kind: EntityKind,
    entity_uri: &str,
    incoming_version: u64,
) -> Result<bool, sqlx::Error> {
    let max_version: Option<i64> = sqlx::query_scalar(
        "SELECT MAX(version) FROM sync_remote_version \
          WHERE entity_kind = $1 AND entity_uri = $2",
    )
    .bind(entity_kind.as_str())
    .bind(entity_uri)
    .fetch_one(pool)
    .await?;
    Ok(max_version.is_some_and(|v| u64::try_from(v.max(0)).unwrap_or(0) >= incoming_version))
}

/// Marks a remote entity as tombstoned and soft-deletes it locally if it is a status.
///
/// Returns `Ok(true)` when the tombstone was accepted, `Ok(false)` when ignored because
/// a newer-or-equal live version is already held. A tombstone is only accepted when its
/// version is strictly newer than held live state (or re-confirms an existing tombstone),
/// and the version check and status soft-delete commit atomically.
pub async fn apply_remote_tombstone(
    pool: &PgPool,
    peer_domain: &str,
    entity_kind: EntityKind,
    entity_uri: &str,
    version: u64,
) -> Result<bool, sqlx::Error> {
    let mut tx = pool.begin().await?;
    let version_i64 = i64::try_from(version).unwrap_or(i64::MAX);
    let accepted: Option<i64> = sqlx::query_scalar(
        "INSERT INTO sync_remote_version \
             (peer_domain, entity_kind, entity_uri, version, tombstoned, updated_at) \
         VALUES (lower($1), $2, $3, $4, true, now()) \
         ON CONFLICT (peer_domain, entity_kind, entity_uri) DO UPDATE SET \
             version = GREATEST(sync_remote_version.version, EXCLUDED.version), \
             tombstoned = true, \
             updated_at = now() \
         WHERE sync_remote_version.version < EXCLUDED.version \
            OR (sync_remote_version.version = EXCLUDED.version AND sync_remote_version.tombstoned) \
         RETURNING version",
    )
    .bind(peer_domain)
    .bind(entity_kind.as_str())
    .bind(entity_uri)
    .bind(version_i64)
    .fetch_optional(&mut *tx)
    .await?;
    if accepted.is_none() {
        tx.rollback().await?;
        return Ok(false);
    }
    if entity_kind == EntityKind::Status {
        sqlx::query(
            "UPDATE status SET deleted_at = COALESCE(deleted_at, now()) \
              WHERE uri = $1 AND NOT local",
        )
        .bind(entity_uri)
        .execute(&mut *tx)
        .await?;
    }
    tx.commit().await?;
    Ok(true)
}

/// Marks a remote entity as deleted based on local Level 1 inventory reconciliation.
///
/// Unlike a remote tombstone this records the last known provider version instead of a
/// synthetic sentinel, so a later provider live event or fetch with a higher version can
/// resurrect the entity. Returns `Ok(false)` when the held version has already advanced
/// past `known_version`.
pub async fn mark_remote_entity_inferred_deleted(
    pool: &PgPool,
    peer_domain: &str,
    entity_kind: EntityKind,
    entity_uri: &str,
    known_version: u64,
) -> Result<bool, sqlx::Error> {
    let mut tx = pool.begin().await?;
    let version_i64 = i64::try_from(known_version).unwrap_or(i64::MAX);
    let accepted: Option<i64> = sqlx::query_scalar(
        "INSERT INTO sync_remote_version \
             (peer_domain, entity_kind, entity_uri, version, tombstoned, updated_at) \
         VALUES (lower($1), $2, $3, $4, true, now()) \
         ON CONFLICT (peer_domain, entity_kind, entity_uri) DO UPDATE SET \
             version = GREATEST(sync_remote_version.version, EXCLUDED.version), \
             tombstoned = true, \
             updated_at = now() \
         WHERE sync_remote_version.version <= EXCLUDED.version \
         RETURNING version",
    )
    .bind(peer_domain)
    .bind(entity_kind.as_str())
    .bind(entity_uri)
    .bind(version_i64)
    .fetch_optional(&mut *tx)
    .await?;
    if accepted.is_none() {
        tx.rollback().await?;
        return Ok(false);
    }
    if entity_kind == EntityKind::Status {
        sqlx::query(
            "UPDATE status SET deleted_at = COALESCE(deleted_at, now()) \
              WHERE uri = $1 AND NOT local",
        )
        .bind(entity_uri)
        .execute(&mut *tx)
        .await?;
    }
    tx.commit().await?;
    Ok(true)
}

/// Idempotently applies a live or delta [`DeltaEvent`] into local Postgres storage.
///
/// Returns `Ok(true)` when applied, `Ok(false)` when skipped as stale/already-applied.
pub async fn apply_remote_event(
    pool: &PgPool,
    peer_domain: &str,
    event: &DeltaEvent,
) -> Result<bool, sqlx::Error> {
    if event.op.is_removal() {
        return apply_remote_tombstone(
            pool,
            peer_domain,
            event.entity_kind,
            &event.entity_uri,
            event.version,
        )
        .await;
    }

    let existing_ver: Option<i64> = sqlx::query_scalar(
        "SELECT version FROM sync_remote_version \
          WHERE lower(peer_domain) = lower($1) AND entity_kind = $2 AND entity_uri = $3",
    )
    .bind(peer_domain)
    .bind(event.entity_kind.as_str())
    .bind(&event.entity_uri)
    .fetch_optional(pool)
    .await?;

    if existing_ver.is_some_and(|v| u64::try_from(v.max(0)).unwrap_or(0) >= event.version) {
        return Ok(false);
    }

    if event.op == SyncOp::Counters && event.entity_kind == EntityKind::Status {
        apply_remote_counters(pool, &event.entity_uri, &event.payload).await?;
    } else {
        apply_remote_payload(
            pool,
            peer_domain,
            event.entity_kind,
            &event.entity_uri,
            event.actor_uri.as_deref(),
            &event.origin_host,
            &event.payload,
        )
        .await?;
    }

    record_remote_version(
        pool,
        peer_domain,
        event.entity_kind,
        &event.entity_uri,
        event.actor_uri.as_deref(),
        event.version,
        event.op != SyncOp::Counters,
    )
    .await?;
    Ok(true)
}

/// Idempotently applies a hydrated [`FetchEntity`] returned by `POST /fetch`.
pub async fn apply_remote_entity(
    pool: &PgPool,
    peer_domain: &str,
    entity: &FetchEntity,
) -> Result<bool, sqlx::Error> {
    if entity.tombstoned {
        return apply_remote_tombstone(
            pool,
            peer_domain,
            entity.entity_kind,
            &entity.entity_uri,
            entity.version,
        )
        .await;
    }
    let existing_ver: Option<i64> = sqlx::query_scalar(
        "SELECT version FROM sync_remote_version \
          WHERE lower(peer_domain) = lower($1) AND entity_kind = $2 AND entity_uri = $3",
    )
    .bind(peer_domain)
    .bind(entity.entity_kind.as_str())
    .bind(&entity.entity_uri)
    .fetch_optional(pool)
    .await?;

    if existing_ver.is_some_and(|v| u64::try_from(v.max(0)).unwrap_or(0) >= entity.version) {
        return Ok(false);
    }

    apply_remote_payload(
        pool,
        peer_domain,
        entity.entity_kind,
        &entity.entity_uri,
        entity.actor_uri.as_deref(),
        &entity.origin_host,
        &entity.payload,
    )
    .await?;

    record_remote_version(
        pool,
        peer_domain,
        entity.entity_kind,
        &entity.entity_uri,
        entity.actor_uri.as_deref(),
        entity.version,
        true,
    )
    .await?;
    Ok(true)
}

/// Records the latest remote version for a live payload or counter event.
///
/// `clear_tombstone` is true only for authoritative live payload/fetch applies; counter
/// events advance the version without un-tombstoning a deleted entity.
async fn record_remote_version(
    pool: &PgPool,
    peer_domain: &str,
    entity_kind: EntityKind,
    entity_uri: &str,
    actor_uri: Option<&str>,
    version: u64,
    clear_tombstone: bool,
) -> Result<(), sqlx::Error> {
    let version_i64 = i64::try_from(version).unwrap_or(i64::MAX);
    sqlx::query(
        "INSERT INTO sync_remote_version \
             (peer_domain, entity_kind, entity_uri, actor_uri, version, tombstoned, updated_at) \
         VALUES (lower($1), $2, $3, $4, $5, false, now()) \
         ON CONFLICT (peer_domain, entity_kind, entity_uri) DO UPDATE SET \
             actor_uri = COALESCE(EXCLUDED.actor_uri, sync_remote_version.actor_uri), \
             version = GREATEST(sync_remote_version.version, EXCLUDED.version), \
             tombstoned = sync_remote_version.tombstoned AND NOT $6, \
             updated_at = now()",
    )
    .bind(peer_domain)
    .bind(entity_kind.as_str())
    .bind(entity_uri)
    .bind(actor_uri)
    .bind(version_i64)
    .bind(clear_tombstone)
    .execute(pool)
    .await?;
    Ok(())
}

async fn apply_remote_counters(
    pool: &PgPool,
    entity_uri: &str,
    payload: &Value,
) -> Result<(), sqlx::Error> {
    let status_id: Option<String> =
        sqlx::query_scalar("SELECT id FROM status WHERE uri = $1 AND deleted_at IS NULL")
            .bind(entity_uri)
            .fetch_optional(pool)
            .await?;
    let Some(status_id) = status_id else {
        return Ok(());
    };
    let reactions = payload
        .get("reactions")
        .and_then(Value::as_object)
        .map(|obj| {
            obj.iter()
                .filter_map(|(k, v)| v.as_i64().map(|n| (k.clone(), n)))
                .collect::<BTreeMap<_, _>>()
        });
    let counts = RemoteStatusCounts {
        favourites_count: payload.get("favourites_count").and_then(Value::as_i64),
        reblogs_count: payload.get("reblogs_count").and_then(Value::as_i64),
        replies_count: payload.get("replies_count").and_then(Value::as_i64),
        reactions,
        reaction_emojis: None,
    };
    if !counts.is_empty() {
        remote_counts::record_inline(pool, &status_id, &counts).await?;
    }
    Ok(())
}

#[allow(clippy::too_many_lines)]
async fn apply_remote_payload(
    pool: &PgPool,
    peer_domain: &str,
    entity_kind: EntityKind,
    entity_uri: &str,
    actor_uri: Option<&str>,
    origin_host: &str,
    payload: &Value,
) -> Result<(), sqlx::Error> {
    match entity_kind {
        EntityKind::Account => {
            let username = payload
                .get("username")
                .and_then(Value::as_str)
                .unwrap_or("unknown");
            let domain = payload
                .get("origin_host")
                .and_then(Value::as_str)
                .filter(|d| !d.is_empty())
                .unwrap_or(origin_host);
            let display_name = payload
                .get("display_name")
                .and_then(Value::as_str)
                .unwrap_or("");
            let note = payload.get("note").and_then(Value::as_str).unwrap_or("");
            let avatar_url = payload.get("avatar_url").and_then(Value::as_str);
            let header_url = payload.get("header_url").and_then(Value::as_str);
            let locked = payload
                .get("locked")
                .and_then(Value::as_bool)
                .unwrap_or(false);
            let bot = payload.get("bot").and_then(Value::as_bool).unwrap_or(false);
            let remote = crate::accounts::RemoteAccount {
                uri: entity_uri,
                username,
                domain,
                display_name,
                note,
                avatar_url,
                header_url,
                inbox_url: payload.get("inbox_url").and_then(Value::as_str),
                shared_inbox_url: payload.get("shared_inbox_url").and_then(Value::as_str),
                public_key_pem: payload.get("public_key_pem").and_then(Value::as_str),
                locked,
                bot,
            };
            let _ = crate::accounts::upsert_remote(pool, &remote).await?;
        }
        EntityKind::Status => {
            let resolved_actor = actor_uri
                .or_else(|| payload.get("actor_uri").and_then(Value::as_str))
                .unwrap_or("");
            if resolved_actor.is_empty() {
                return Ok(());
            }
            let author = if let Some(acct) = crate::accounts::by_uri(pool, resolved_actor).await? {
                acct
            } else {
                let username = payload
                    .get("username")
                    .and_then(Value::as_str)
                    .unwrap_or("unknown");
                let domain = if origin_host.is_empty() {
                    peer_domain
                } else {
                    origin_host
                };
                let remote = crate::accounts::RemoteAccount {
                    uri: resolved_actor,
                    username,
                    domain,
                    display_name: payload
                        .get("display_name")
                        .and_then(Value::as_str)
                        .unwrap_or(username),
                    note: "",
                    avatar_url: None,
                    header_url: None,
                    inbox_url: None,
                    shared_inbox_url: None,
                    public_key_pem: None,
                    locked: false,
                    bot: false,
                };
                crate::accounts::upsert_remote(pool, &remote).await?
            };
            let content = payload.get("content").and_then(Value::as_str).unwrap_or("");
            let content_html = payload
                .get("content_html")
                .and_then(Value::as_str)
                .unwrap_or(content);
            let spoiler_text = payload
                .get("spoiler_text")
                .and_then(Value::as_str)
                .unwrap_or("");
            let sensitive = payload
                .get("sensitive")
                .and_then(Value::as_bool)
                .unwrap_or(false);
            let created_at = payload
                .get("created_at")
                .and_then(Value::as_str)
                .and_then(|s| DateTime::parse_from_rfc3339(s).ok())
                .map_or_else(Utc::now, |dt| dt.with_timezone(&Utc));
            let language = payload
                .get("language")
                .and_then(Value::as_str)
                .and_then(crate::statuses::normalize_language);

            let id = Id::new().to_string();
            let new_status = NewRemoteStatus {
                id: &id,
                account_id: &author.id,
                uri: entity_uri,
                content,
                content_html,
                spoiler_text,
                sensitive,
                visibility: "public",
                language: language.as_deref(),
                in_reply_to_id: None,
                in_reply_to_account_id: None,
                created_at,
            };
            let row = crate::statuses::upsert_remote(pool, &new_status).await?;
            // Ensure a previously soft-deleted status resurrected by a newer version clears deleted_at.
            sqlx::query(
                "UPDATE status SET deleted_at = NULL WHERE id = $1 AND deleted_at IS NOT NULL",
            )
            .bind(&row.id)
            .execute(pool)
            .await?;
            apply_remote_counters(pool, entity_uri, payload).await?;
        }
        _ => {}
    }
    Ok(())
}

type LeaseTuple = (
    String,
    String,
    Vec<String>,
    Json<SyncFilter>,
    i32,
    bool,
    String,
    i32,
    Option<i32>,
    Option<i32>,
    i64,
    DateTime<Utc>,
    DateTime<Utc>,
    Option<DateTime<Utc>>,
);

fn lease_from_tuple(t: LeaseTuple) -> LeaseRow {
    LeaseRow {
        id: t.0,
        peer_domain: t.1,
        granted_scopes: t.2,
        filter: t.3 .0,
        batch_window_ms: t.4,
        suppress_ap_push: t.5,
        payload_tier: t.6,
        max_inline_bytes: t.7,
        max_events_per_sec: t.8,
        max_bytes_per_sec: t.9,
        cursor_seq: t.10,
        created_at: t.11,
        expires_at: t.12,
        revoked_at: t.13,
    }
}

type SubscriptionTuple = (
    String,
    String,
    String,
    Option<String>,
    Vec<String>,
    Json<SyncFilter>,
    bool,
    i64,
    Option<DateTime<Utc>>,
    Option<DateTime<Utc>>,
    Option<DateTime<Utc>>,
    String,
    Option<String>,
    DateTime<Utc>,
);

fn subscription_from_tuple(t: SubscriptionTuple) -> SubscriptionRow {
    SubscriptionRow {
        peer_domain: t.0,
        base_url: t.1,
        conformance: t.2,
        lease_id: t.3,
        granted_scopes: t.4,
        filter: t.5 .0,
        suppress_ap_push: t.6,
        last_applied_seq: t.7,
        lease_expires_at: t.8,
        last_synced_at: t.9,
        last_reconciled_at: t.10,
        status: t.11,
        last_error: t.12,
        updated_at: t.13,
    }
}

#[derive(sqlx::FromRow)]
struct StatusSnapshotRow {
    id: String,
    entity_uri: String,
    actor_uri: String,
    origin_host: String,
    username: String,
    display_name: String,
    content: String,
    content_html: String,
    spoiler_text: String,
    sensitive: bool,
    language: Option<String>,
    created_at: DateTime<Utc>,
    edited_at: Option<DateTime<Utc>>,
    version: i64,
    favourites_count: i64,
    reblogs_count: i64,
    replies_count: i64,
}

fn status_snapshot_json(r: &StatusSnapshotRow) -> Value {
    json!({
        "entity_kind": "status",
        "entity_uri": r.entity_uri,
        "actor_uri": r.actor_uri,
        "origin_host": r.origin_host,
        "username": r.username,
        "display_name": r.display_name,
        "content": r.content,
        "content_html": r.content_html,
        "spoiler_text": r.spoiler_text,
        "sensitive": r.sensitive,
        "language": r.language,
        "created_at": r.created_at.to_rfc3339(),
        "edited_at": r.edited_at.map(|dt| dt.to_rfc3339()),
        "version": r.version.max(1),
        "favourites_count": r.favourites_count,
        "reblogs_count": r.reblogs_count,
        "replies_count": r.replies_count,
    })
}

#[derive(sqlx::FromRow)]
struct AccountSnapshotRow {
    id: String,
    entity_uri: String,
    origin_host: String,
    username: String,
    display_name: String,
    note: String,
    avatar_url: Option<String>,
    header_url: Option<String>,
    locked: bool,
    bot: bool,
    created_at: DateTime<Utc>,
    version: i64,
}

fn account_snapshot_json(r: &AccountSnapshotRow) -> Value {
    json!({
        "entity_kind": "account",
        "entity_uri": r.entity_uri,
        "actor_uri": r.entity_uri,
        "origin_host": r.origin_host,
        "username": r.username,
        "display_name": r.display_name,
        "note": r.note,
        "avatar_url": r.avatar_url,
        "header_url": r.header_url,
        "locked": r.locked,
        "bot": r.bot,
        "created_at": r.created_at.to_rfc3339(),
        "version": r.version.max(1),
    })
}

/// Computes expiry timestamp clamped cleanly from `ttl_secs`.
#[must_use]
pub fn lease_expires_at(now: DateTime<Utc>, ttl_secs: u64) -> DateTime<Utc> {
    let clamped = i64::try_from(ttl_secs).unwrap_or(604_800).max(60);
    now + Duration::seconds(clamped)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn lease_row_active_check_and_wire_conversion() {
        let now = Utc::now();
        let row = LeaseRow {
            id: "l1".to_owned(),
            peer_domain: "peer.example".to_owned(),
            granted_scopes: vec!["statuses".to_owned(), "deletes".to_owned()],
            filter: SyncFilter::instance_public_origin_only(),
            batch_window_ms: 0,
            suppress_ap_push: true,
            payload_tier: "inline_compact".to_owned(),
            max_inline_bytes: 256 * 1024,
            max_events_per_sec: None,
            max_bytes_per_sec: None,
            cursor_seq: 42,
            created_at: now - Duration::minutes(5),
            expires_at: now + Duration::hours(1),
            revoked_at: None,
        };
        assert!(row.is_active(now));
        let wire = row.to_wire(vec![SyncScope::Graphs]);
        assert_eq!(wire.lease_id, "l1");
        assert_eq!(wire.cursor_seq, 42);
        assert_eq!(
            wire.granted_scopes,
            vec![SyncScope::Statuses, SyncScope::Deletes]
        );
        assert_eq!(wire.denied_scopes, vec![SyncScope::Graphs]);

        let revoked = LeaseRow {
            revoked_at: Some(now),
            ..row.clone()
        };
        assert!(!revoked.is_active(now));
    }

    #[test]
    fn lease_expiry_helper_clamps_minimum_ttl() {
        let now = Utc::now();
        let expires = lease_expires_at(now, 1);
        assert!((expires - now).num_seconds() >= 60);
    }
}
