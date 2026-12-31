//! Version-guarded remote apply paths for Nodus Sync Protocol v1 listener state.
//!
//! These tests pin the tombstone/version race semantics: stale tombstones never delete
//! newer live state, counter events never clear a tombstone, and Level 1 inferred deletes
//! record the known provider version so later live updates can resurrect the entity.

use chrono::{DateTime, Utc};
use nodus_server_sdk::sync::{DeltaEvent, EntityKind, SyncOp, SyncScope};
use nodus_server_store::sync;
use serde_json::json;
use sqlx::PgPool;

const PEER: &str = "peer.example";
const ACTOR_URI: &str = "https://peer.example/users/alice";

fn live_status_event(version: u64, uri: &str, content: &str) -> DeltaEvent {
    DeltaEvent {
        seq: 0,
        occurred_at: Utc::now(),
        scope: SyncScope::Statuses,
        op: SyncOp::Upsert,
        entity_kind: EntityKind::Status,
        entity_uri: uri.to_owned(),
        actor_uri: Some(ACTOR_URI.to_owned()),
        origin_host: PEER.to_owned(),
        version,
        payload: json!({
            "entity_kind": "status",
            "entity_uri": uri,
            "actor_uri": ACTOR_URI,
            "origin_host": PEER,
            "username": "alice",
            "display_name": "Alice",
            "content": content,
            "content_html": format!("<p>{content}</p>"),
            "visibility": "public",
        }),
        payload_ref: None,
        relay: None,
        idempotency_key: None,
    }
}

fn removal_event(op: SyncOp, version: u64, uri: &str) -> DeltaEvent {
    DeltaEvent {
        seq: 0,
        occurred_at: Utc::now(),
        scope: SyncScope::Deletes,
        op,
        entity_kind: EntityKind::Status,
        entity_uri: uri.to_owned(),
        actor_uri: Some(ACTOR_URI.to_owned()),
        origin_host: PEER.to_owned(),
        version,
        payload: json!({}),
        payload_ref: None,
        relay: None,
        idempotency_key: None,
    }
}

fn counters_event(version: u64, uri: &str) -> DeltaEvent {
    DeltaEvent {
        seq: 0,
        occurred_at: Utc::now(),
        scope: SyncScope::Interactions,
        op: SyncOp::Counters,
        entity_kind: EntityKind::Status,
        entity_uri: uri.to_owned(),
        actor_uri: Some(ACTOR_URI.to_owned()),
        origin_host: PEER.to_owned(),
        version,
        payload: json!({"favourites_count": 9, "reblogs_count": 2}),
        payload_ref: None,
        relay: None,
        idempotency_key: None,
    }
}

async fn remote_version(pool: &PgPool, uri: &str) -> (i64, bool) {
    sqlx::query_as(
        "SELECT version, tombstoned FROM sync_remote_version \
          WHERE peer_domain = $1 AND entity_kind = 'status' AND entity_uri = $2",
    )
    .bind(PEER)
    .bind(uri)
    .fetch_one(pool)
    .await
    .expect("sync_remote_version row")
}

async fn status_deleted_at(pool: &PgPool, uri: &str) -> Option<DateTime<Utc>> {
    sqlx::query_scalar("SELECT deleted_at FROM status WHERE uri = $1")
        .bind(uri)
        .fetch_one(pool)
        .await
        .expect("status row")
}

#[sqlx::test(migrations = "./migrations")]
async fn stale_and_equal_tombstones_do_not_delete_newer_live_status(pool: PgPool) {
    let uri = "https://peer.example/statuses/stale-tombstone";
    assert!(
        sync::apply_remote_event(&pool, PEER, &live_status_event(5, uri, "live v5"))
            .await
            .expect("apply live v5")
    );
    assert_eq!(status_deleted_at(&pool, uri).await, None);

    let stale_delete = removal_event(SyncOp::Delete, 2, uri);
    assert!(!sync::apply_remote_event(&pool, PEER, &stale_delete)
        .await
        .expect("stale delete ignored"));
    assert_eq!(remote_version(&pool, uri).await, (5, false));
    assert_eq!(status_deleted_at(&pool, uri).await, None);

    assert!(
        !sync::apply_remote_tombstone(&pool, PEER, EntityKind::Status, uri, 5)
            .await
            .expect("equal tombstone ignored")
    );
    assert_eq!(remote_version(&pool, uri).await, (5, false));
    assert_eq!(status_deleted_at(&pool, uri).await, None);
}

#[sqlx::test(migrations = "./migrations")]
async fn newer_tombstone_soft_deletes_status_and_records_version(pool: PgPool) {
    let uri = "https://peer.example/statuses/newer-tombstone";
    assert!(
        sync::apply_remote_event(&pool, PEER, &live_status_event(5, uri, "live v5"))
            .await
            .expect("apply live v5")
    );

    let tombstone = removal_event(SyncOp::Tombstone, 6, uri);
    assert!(sync::apply_remote_event(&pool, PEER, &tombstone)
        .await
        .expect("newer tombstone accepted"));
    assert_eq!(remote_version(&pool, uri).await, (6, true));
    assert!(status_deleted_at(&pool, uri).await.is_some());
}

#[sqlx::test(migrations = "./migrations")]
async fn counters_after_tombstone_preserve_tombstone_until_live_payload(pool: PgPool) {
    let uri = "https://peer.example/statuses/counters-after-tombstone";
    assert!(
        sync::apply_remote_event(&pool, PEER, &live_status_event(1, uri, "live v1"))
            .await
            .expect("apply live v1")
    );
    assert!(
        sync::apply_remote_tombstone(&pool, PEER, EntityKind::Status, uri, 2)
            .await
            .expect("tombstone v2 accepted")
    );
    assert_eq!(remote_version(&pool, uri).await, (2, true));
    assert!(status_deleted_at(&pool, uri).await.is_some());

    assert!(
        sync::apply_remote_event(&pool, PEER, &counters_event(3, uri))
            .await
            .expect("counters v3 applied")
    );
    assert_eq!(remote_version(&pool, uri).await, (3, true));
    assert!(
        status_deleted_at(&pool, uri).await.is_some(),
        "counters must not un-tombstone a deleted status"
    );

    assert!(
        sync::apply_remote_event(&pool, PEER, &live_status_event(4, uri, "live v4"))
            .await
            .expect("live v4 resurrects")
    );
    assert_eq!(remote_version(&pool, uri).await, (4, false));
    assert_eq!(status_deleted_at(&pool, uri).await, None);
}

#[sqlx::test(migrations = "./migrations")]
async fn inferred_tombstone_records_known_version_and_allows_later_live_resurrection(pool: PgPool) {
    let uri = "https://peer.example/statuses/inferred-delete";
    assert!(
        sync::apply_remote_event(&pool, PEER, &live_status_event(5, uri, "live v5"))
            .await
            .expect("apply live v5")
    );

    assert!(
        sync::mark_remote_entity_inferred_deleted(&pool, PEER, EntityKind::Status, uri, 5)
            .await
            .expect("inferred delete accepted")
    );
    assert_eq!(
        remote_version(&pool, uri).await,
        (5, true),
        "inferred delete keeps the known provider version instead of a sentinel"
    );
    assert!(status_deleted_at(&pool, uri).await.is_some());

    assert!(
        sync::apply_remote_event(&pool, PEER, &live_status_event(6, uri, "live v6"))
            .await
            .expect("higher-version live event resurrects")
    );
    assert_eq!(remote_version(&pool, uri).await, (6, false));
    assert_eq!(status_deleted_at(&pool, uri).await, None);

    assert!(
        !sync::mark_remote_entity_inferred_deleted(&pool, PEER, EntityKind::Status, uri, 5)
            .await
            .expect("stale inferred delete ignored")
    );
    assert_eq!(remote_version(&pool, uri).await, (6, false));
    assert_eq!(status_deleted_at(&pool, uri).await, None);
}
