//! Per-peer supervisor task for `nodus-sync-listener`.
//!
//! Handles manifest discovery, Level 1 eventless dedup reconciliation
//! (`reconcile/buckets` -> `inventory` -> `fetch`), Level 2 lease creation/renewal,
//! cold-start `snapshot`, live SSE/WS tailing with `GapTracker`, local write batching,
//! heartbeat drift checks, and jittered exponential backoff.

use std::sync::Arc;
use std::time::{Duration, Instant};

use chrono::Utc;
use futures_util::StreamExt as _;
use nodus_server_sdk::sync::{
    build_bucket_digests, diff_buckets, diff_inventory, BatchDecision, CreateLeaseRequest,
    DeltaBatch, DeltaEvent, DeltaRequest, FetchRequest, FilterMode, GapAction, GapNotice,
    GapTracker, HeartbeatFrame, Lease, PatchLeaseRequest, ReconcileBucketsRequest,
    ReconcileInventoryRequest, SnapshotRequest, StartFrom, SyncScope, WsServerMessage,
    DEFAULT_BUCKET_COUNT,
};
use nodus_server_store::sync::{self, SubscriptionRow};
use nodus_server_store::Store;
use tokio::sync::Notify;
use tracing::{debug, info, warn};

use crate::client::{ClientError, SyncClient};
use crate::config::{ListenerConfig, StreamTransport};
use crate::sse::SseParser;

const MAX_WRITE_BATCH: usize = 50;
const WRITE_FLUSH_INTERVAL: Duration = Duration::from_millis(250);
const HEARTBEAT_DRIFT_GRACE: Duration = Duration::from_secs(30);
const BACKOFF_BASE_SECS: u64 = 2;
const BACKOFF_CAP_SECS: u64 = 60;

/// Runs the supervision loop for a single remote peer until cancelled.
pub async fn run_peer_loop(
    store: Store,
    client: SyncClient,
    config: Arc<ListenerConfig>,
    initial: SubscriptionRow,
    reconcile_wake: Arc<Notify>,
) {
    let mut sub = initial;
    let mut attempt: u32 = 0;

    loop {
        let result = run_peer_once(&store, &client, &config, &mut sub, &reconcile_wake).await;
        match result {
            Ok(()) => {
                attempt = 0;
            }
            Err(ClientError::Backoff { retry_after_secs }) => {
                let msg = format!("backing off for {retry_after_secs}s");
                warn!(peer = %sub.peer_domain, "{msg}");
                let _ = sync::update_subscription_error(store.pool(), &sub.peer_domain, &msg).await;
                tokio::time::sleep(Duration::from_secs(retry_after_secs)).await;
            }
            Err(error) => {
                let msg = error.to_string();
                warn!(peer = %sub.peer_domain, %msg, "sync cycle failed");
                let _ = sync::update_subscription_error(store.pool(), &sub.peer_domain, &msg).await;
                let wait = backoff_secs(attempt);
                attempt = attempt.saturating_add(1);
                tokio::select! {
                    () = tokio::time::sleep(Duration::from_secs(wait)) => {}
                    () = reconcile_wake.notified() => {}
                }
            }
        }
    }
}

async fn run_peer_once(
    store: &Store,
    client: &SyncClient,
    config: &ListenerConfig,
    sub: &mut SubscriptionRow,
    reconcile_wake: &Arc<Notify>,
) -> Result<(), ClientError> {
    let manifest = client.discover(&sub.base_url).await?;

    // Level 1 dedup-only peer: no lease or event stream.
    if !manifest.supports_stream() {
        reconcile_peer_dedup(store, client, sub, manifest.policy.max_fetch_items).await?;
        tokio::select! {
            () = tokio::time::sleep(config.reconcile_interval) => {}
            () = reconcile_wake.notified() => {}
        }
        return Ok(());
    }

    let lease = ensure_lease(store, client, config, sub).await?;
    let mut last_seq = u64::try_from(sub.last_applied_seq.max(0)).unwrap_or(0);

    // Cold-start snapshot bootstrap for full instance_public peers.
    if last_seq == 0 && sub.filter.mode == FilterMode::InstancePublic {
        match run_snapshot_bootstrap(store, client, sub, &lease).await {
            Ok(seq) => {
                last_seq = seq;
                let _ = sync::update_subscription_progress(
                    store.pool(),
                    &sub.peer_domain,
                    "stream",
                    Some(&lease.lease_id),
                    &lease.granted_scopes,
                    Some(lease.expires_at),
                    last_seq,
                    true,
                )
                .await;
            }
            Err(error) => {
                warn!(peer = %sub.peer_domain, %error, "snapshot bootstrap failed; falling back to delta");
            }
        }
    }

    // Catch up any delta missed while disconnected.
    match catch_up_delta(store, client, sub, &lease.lease_id, last_seq, None).await {
        Ok(new_seq) => last_seq = new_seq,
        Err(ClientError::CursorExpired { .. }) => {
            let rec_seq =
                reconcile_peer_dedup(store, client, sub, manifest.policy.max_fetch_items).await?;
            last_seq = catch_up_delta(store, client, sub, &lease.lease_id, rec_seq, None).await?;
        }
        Err(ClientError::LeaseExpired) => {
            sub.lease_id = None;
            return Ok(());
        }
        Err(other) => return Err(other),
    }

    sub.last_applied_seq = i64::try_from(last_seq).unwrap_or(i64::MAX);
    let _ = sync::update_subscription_progress(
        store.pool(),
        &sub.peer_domain,
        "stream",
        Some(&lease.lease_id),
        &lease.granted_scopes,
        Some(lease.expires_at),
        last_seq,
        false,
    )
    .await;

    // Tail live stream until error, lease renewal time, or forced reconcile wake.
    let ttl_half = (lease.expires_at - lease.created_at)
        .to_std()
        .unwrap_or(Duration::from_secs(3600))
        / 2;
    let renew_at = Instant::now() + ttl_half.max(Duration::from_secs(60));
    match config.transport {
        StreamTransport::Sse => {
            tail_sse_stream(
                store,
                client,
                sub,
                &lease,
                last_seq,
                renew_at,
                manifest.policy.max_fetch_items,
                reconcile_wake,
            )
            .await
        }
        StreamTransport::WebSocket => {
            tail_ws_stream(
                store,
                client,
                sub,
                &lease,
                last_seq,
                renew_at,
                manifest.policy.max_fetch_items,
                reconcile_wake,
            )
            .await
        }
    }
}

async fn ensure_lease(
    store: &Store,
    client: &SyncClient,
    config: &ListenerConfig,
    sub: &mut SubscriptionRow,
) -> Result<Lease, ClientError> {
    if let Some(ref existing_id) = sub.lease_id {
        let should_renew = sub
            .lease_expires_at
            .is_none_or(|exp| exp - Utc::now() < chrono::Duration::hours(6));
        if should_renew {
            let patch = PatchLeaseRequest {
                requested_ttl_secs: Some(86_400),
                ..PatchLeaseRequest::default()
            };
            match client.patch_lease(&sub.base_url, existing_id, &patch).await {
                Ok(lease) => {
                    sub.lease_expires_at = Some(lease.expires_at);
                    return Ok(lease);
                }
                Err(
                    ClientError::LeaseExpired
                    | ClientError::Http {
                        status: reqwest::StatusCode::NOT_FOUND,
                        ..
                    },
                ) => {
                    sub.lease_id = None;
                }
                Err(e) => return Err(e),
            }
        }
    }

    let req = CreateLeaseRequest {
        requested_scopes: SyncScope::ALL.to_vec(),
        filter: sub.filter.clone(),
        requested_ttl_secs: Some(86_400),
        batch_window_ms: Some(0),
        suppress_ap_push: sub.suppress_ap_push && config.suppress_ap_push,
        start_from: if sub.last_applied_seq > 0 {
            StartFrom::Seq(u64::try_from(sub.last_applied_seq).unwrap_or(0))
        } else if sub.filter.mode == FilterMode::InstancePublic {
            StartFrom::Snapshot
        } else {
            StartFrom::Now
        },
    };
    let lease = client.create_lease(&sub.base_url, &req).await?;
    sub.lease_id = Some(lease.lease_id.clone());
    sub.lease_expires_at = Some(lease.expires_at);
    let _ = sync::update_subscription_progress(
        store.pool(),
        &sub.peer_domain,
        "stream",
        Some(&lease.lease_id),
        &lease.granted_scopes,
        Some(lease.expires_at),
        u64::try_from(sub.last_applied_seq.max(0)).unwrap_or(0),
        false,
    )
    .await;
    info!(peer = %sub.peer_domain, lease_id = %lease.lease_id, "opened NSP lease");
    Ok(lease)
}

async fn run_snapshot_bootstrap(
    store: &Store,
    client: &SyncClient,
    sub: &SubscriptionRow,
    lease: &Lease,
) -> Result<u64, ClientError> {
    let mut snapshot_seq: Option<u64> = None;
    for scope in [SyncScope::Profiles, SyncScope::Statuses] {
        if !lease.granted_scopes.contains(&scope) {
            continue;
        }
        let mut cursor: Option<String> = None;
        loop {
            let req = SnapshotRequest {
                lease_id: lease.lease_id.clone(),
                scope,
                snapshot_seq,
                cursor: cursor.clone(),
                limit: Some(100),
            };
            let resp = client.snapshot(&sub.base_url, &req).await?;
            snapshot_seq = Some(resp.snapshot_seq);
            for item in resp.items {
                if let Some(ev) = snapshot_item_to_event(scope, &sub.peer_domain, item) {
                    let _ = sync::apply_remote_event(store.pool(), &sub.peer_domain, &ev).await;
                }
            }
            if !resp.has_more || resp.next_cursor.is_none() {
                break;
            }
            cursor = resp.next_cursor;
        }
    }
    Ok(snapshot_seq.unwrap_or(0))
}

fn snapshot_item_to_event(
    scope: SyncScope,
    peer_domain: &str,
    payload: serde_json::Value,
) -> Option<DeltaEvent> {
    let entity_uri = payload.get("entity_uri")?.as_str()?.to_owned();
    let version = payload
        .get("version")
        .and_then(serde_json::Value::as_u64)
        .unwrap_or(1);
    let origin_host = payload
        .get("origin_host")
        .and_then(serde_json::Value::as_str)
        .unwrap_or(peer_domain)
        .to_owned();
    let actor_uri = payload
        .get("actor_uri")
        .and_then(serde_json::Value::as_str)
        .map(str::to_owned);
    Some(DeltaEvent {
        seq: 0,
        occurred_at: Utc::now(),
        scope,
        op: nodus_server_sdk::sync::SyncOp::Upsert,
        entity_kind: scope.entity_kind(),
        entity_uri,
        actor_uri,
        origin_host,
        version,
        payload,
    })
}

async fn catch_up_delta(
    store: &Store,
    client: &SyncClient,
    sub: &SubscriptionRow,
    lease_id: &str,
    after_seq: u64,
    up_to_seq: Option<u64>,
) -> Result<u64, ClientError> {
    let mut cursor = after_seq;
    loop {
        let req = DeltaRequest {
            lease_id: lease_id.to_owned(),
            after_seq: cursor,
            up_to_seq,
            limit: Some(200),
            coalesce: true,
        };
        let resp = client.delta(&sub.base_url, &req).await?;
        for ev in &resp.events {
            if let Err(error) = sync::apply_remote_event(store.pool(), &sub.peer_domain, ev).await {
                warn!(peer = %sub.peer_domain, seq = ev.seq, %error, "failed applying delta event");
            }
        }
        cursor = resp.next_after_seq;
        if !resp.has_more {
            break;
        }
    }
    Ok(cursor)
}

/// Runs Level 1 eventless dedup reconciliation (`buckets` -> `inventory` -> `fetch`).
pub async fn reconcile_peer_dedup(
    store: &Store,
    client: &SyncClient,
    sub: &SubscriptionRow,
    max_fetch_items: usize,
) -> Result<u64, ClientError> {
    let mut reconcile_seq = 0u64;
    let chunk_size = max_fetch_items.clamp(1, 100);

    for scope in [SyncScope::Profiles, SyncScope::Statuses] {
        let kind = scope.entity_kind();
        let local_inv = sync::remote_inventory_for_peer(store.pool(), &sub.peer_domain, kind)
            .await
            .map_err(|e| ClientError::Transport(e.to_string()))?;
        let local_buckets = build_bucket_digests(&local_inv, DEFAULT_BUCKET_COUNT);

        let remote_buckets_resp = client
            .reconcile_buckets(
                &sub.base_url,
                &ReconcileBucketsRequest {
                    scope,
                    filter: sub.filter.clone(),
                    bucket_count: Some(DEFAULT_BUCKET_COUNT),
                },
            )
            .await?;
        reconcile_seq = reconcile_seq.max(remote_buckets_resp.reconcile_seq);

        let mismatched = diff_buckets(&local_buckets, &remote_buckets_resp.buckets);
        if mismatched.is_empty() {
            continue;
        }

        let remote_inv_resp = client
            .reconcile_inventory(
                &sub.base_url,
                &ReconcileInventoryRequest {
                    scope,
                    filter: sub.filter.clone(),
                    bucket_count: remote_buckets_resp.bucket_count,
                    buckets: mismatched,
                },
            )
            .await?;
        reconcile_seq = reconcile_seq.max(remote_inv_resp.reconcile_seq);

        let diff = diff_inventory(&local_inv, &remote_inv_resp.entries);
        for deleted in diff.to_delete {
            let _ = sync::apply_remote_tombstone(
                store.pool(),
                &sub.peer_domain,
                deleted.entity_kind,
                &deleted.entity_uri,
                u64::MAX / 2,
            )
            .await;
        }

        for chunk in diff.to_fetch.chunks(chunk_size) {
            let fetched = client
                .fetch_entities(
                    &sub.base_url,
                    &FetchRequest {
                        items: chunk.to_vec(),
                    },
                )
                .await?;
            reconcile_seq = reconcile_seq.max(fetched.reconcile_seq);
            for entity in fetched.entities {
                let _ = sync::apply_remote_entity(store.pool(), &sub.peer_domain, &entity).await;
            }
        }
    }

    let _ = sync::update_subscription_progress(
        store.pool(),
        &sub.peer_domain,
        "dedup",
        sub.lease_id.as_deref(),
        &[],
        sub.lease_expires_at,
        reconcile_seq,
        true,
    )
    .await;
    info!(peer = %sub.peer_domain, reconcile_seq, "completed dedup reconciliation");
    Ok(reconcile_seq)
}

#[allow(clippy::too_many_arguments, clippy::too_many_lines)]
async fn tail_sse_stream(
    store: &Store,
    client: &SyncClient,
    sub: &mut SubscriptionRow,
    lease: &Lease,
    start_seq: u64,
    renew_at: Instant,
    max_fetch_items: usize,
    reconcile_wake: &Arc<Notify>,
) -> Result<(), ClientError> {
    let resp = client
        .open_sse_stream(&sub.base_url, &lease.lease_id, start_seq)
        .await?;
    let mut bytes_stream = resp.bytes_stream();
    let mut parser = SseParser::new();
    let mut tracker = GapTracker::new(start_seq, 64);
    let mut write_buf: Vec<DeltaEvent> = Vec::with_capacity(MAX_WRITE_BATCH);
    let mut flush_tick = tokio::time::interval(WRITE_FLUSH_INTERVAL);
    let mut drift_since: Option<Instant> = None;

    loop {
        if Instant::now() >= renew_at {
            flush_write_buf(
                store,
                sub,
                lease,
                &mut write_buf,
                tracker.last_applied_seq(),
            )
            .await;
            return Ok(());
        }
        tokio::select! {
            chunk = bytes_stream.next() => {
                let Some(chunk) = chunk else {
                    flush_write_buf(store, sub, lease, &mut write_buf, tracker.last_applied_seq()).await;
                    return Ok(());
                };
                let bytes = chunk.map_err(|e| ClientError::Transport(e.to_string()))?;
                let text = String::from_utf8_lossy(&bytes);
                for frame in parser.push(&text) {
                    match frame.event.as_str() {
                        "batch" => {
                            drift_since = None;
                            if let Ok(batch) = serde_json::from_str::<DeltaBatch>(&frame.data) {
                                handle_live_batch(
                                    store,
                                    client,
                                    sub,
                                    lease,
                                    &mut tracker,
                                    &mut write_buf,
                                    batch,
                                    max_fetch_items,
                                )
                                .await?;
                            }
                        }
                        "gap" => {
                            if let Ok(notice) = serde_json::from_str::<GapNotice>(&frame.data) {
                                handle_gap_notice(
                                    store,
                                    client,
                                    sub,
                                    lease,
                                    &mut tracker,
                                    &mut write_buf,
                                    notice,
                                    max_fetch_items,
                                )
                                .await?;
                            }
                        }
                        "heartbeat" => {
                            if let Ok(hb) = serde_json::from_str::<HeartbeatFrame>(&frame.data) {
                                if hb.head_seq > tracker.last_applied_seq() {
                                    let since = drift_since.get_or_insert_with(Instant::now);
                                    if since.elapsed() > HEARTBEAT_DRIFT_GRACE {
                                        let caught = catch_up_delta(
                                            store,
                                            client,
                                            sub,
                                            &lease.lease_id,
                                            tracker.last_applied_seq(),
                                            None,
                                        )
                                        .await?;
                                        tracker.set_watermark(caught);
                                        drift_since = None;
                                    }
                                } else {
                                    drift_since = None;
                                }
                            }
                        }
                        _ => {}
                    }
                }
            }
            _ = flush_tick.tick() => {
                if !write_buf.is_empty() {
                    flush_write_buf(store, sub, lease, &mut write_buf, tracker.last_applied_seq()).await;
                }
            }
            () = reconcile_wake.notified() => {
                flush_write_buf(store, sub, lease, &mut write_buf, tracker.last_applied_seq()).await;
                let rec_seq = reconcile_peer_dedup(store, client, sub, max_fetch_items).await?;
                tracker.set_watermark(rec_seq);
            }
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn tail_ws_stream(
    store: &Store,
    client: &SyncClient,
    sub: &mut SubscriptionRow,
    lease: &Lease,
    start_seq: u64,
    renew_at: Instant,
    max_fetch_items: usize,
    reconcile_wake: &Arc<Notify>,
) -> Result<(), ClientError> {
    let mut ws = client
        .open_ws_stream(&sub.base_url, &lease.lease_id, start_seq)
        .await?;
    let mut tracker = GapTracker::new(start_seq, 64);
    let mut write_buf: Vec<DeltaEvent> = Vec::with_capacity(MAX_WRITE_BATCH);
    let mut flush_tick = tokio::time::interval(WRITE_FLUSH_INTERVAL);

    loop {
        if Instant::now() >= renew_at {
            flush_write_buf(
                store,
                sub,
                lease,
                &mut write_buf,
                tracker.last_applied_seq(),
            )
            .await;
            return Ok(());
        }
        tokio::select! {
            msg = ws.next() => {
                let Some(Ok(tokio_tungstenite::tungstenite::Message::Text(text))) = msg else {
                    flush_write_buf(store, sub, lease, &mut write_buf, tracker.last_applied_seq()).await;
                    return Ok(());
                };
                if let Ok(frame) = serde_json::from_str::<WsServerMessage>(&text) {
                    match frame {
                        WsServerMessage::Batch { batch } => {
                            handle_live_batch(
                                store,
                                client,
                                sub,
                                lease,
                                &mut tracker,
                                &mut write_buf,
                                batch,
                                max_fetch_items,
                            )
                            .await?;
                        }
                        WsServerMessage::Gap { notice } => {
                            handle_gap_notice(
                                store,
                                client,
                                sub,
                                lease,
                                &mut tracker,
                                &mut write_buf,
                                notice,
                                max_fetch_items,
                            )
                            .await?;
                        }
                        WsServerMessage::Heartbeat { .. } | WsServerMessage::Pong { .. } => {}
                        WsServerMessage::Error { error } => {
                            warn!(peer = %sub.peer_domain, ?error.code, "WS server error");
                            return Ok(());
                        }
                    }
                }
            }
            _ = flush_tick.tick() => {
                if !write_buf.is_empty() {
                    flush_write_buf(store, sub, lease, &mut write_buf, tracker.last_applied_seq()).await;
                }
            }
            () = reconcile_wake.notified() => {
                flush_write_buf(store, sub, lease, &mut write_buf, tracker.last_applied_seq()).await;
                let rec_seq = reconcile_peer_dedup(store, client, sub, max_fetch_items).await?;
                tracker.set_watermark(rec_seq);
            }
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn handle_live_batch(
    store: &Store,
    client: &SyncClient,
    sub: &SubscriptionRow,
    lease: &Lease,
    tracker: &mut GapTracker,
    write_buf: &mut Vec<DeltaEvent>,
    batch: DeltaBatch,
    max_fetch_items: usize,
) -> Result<(), ClientError> {
    match tracker.on_batch(batch) {
        BatchDecision::AlreadyApplied => {}
        BatchDecision::ApplyNow(b) => {
            write_buf.extend(b.events);
            if write_buf.len() >= MAX_WRITE_BATCH {
                flush_write_buf(store, sub, lease, write_buf, tracker.last_applied_seq()).await;
            }
        }
        BatchDecision::NeedDelta {
            after_seq,
            up_to_seq,
        } => {
            flush_write_buf(store, sub, lease, write_buf, after_seq).await;
            let caught = catch_up_delta(
                store,
                client,
                sub,
                &lease.lease_id,
                after_seq,
                Some(up_to_seq),
            )
            .await?;
            let ready = tracker.complete_delta(caught);
            for b in ready {
                write_buf.extend(b.events);
            }
            flush_write_buf(store, sub, lease, write_buf, tracker.last_applied_seq()).await;
        }
        BatchDecision::BufferOverflowReconcile => {
            flush_write_buf(store, sub, lease, write_buf, tracker.last_applied_seq()).await;
            let rec_seq = reconcile_peer_dedup(store, client, sub, max_fetch_items).await?;
            tracker.set_watermark(rec_seq);
        }
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
async fn handle_gap_notice(
    store: &Store,
    client: &SyncClient,
    sub: &SubscriptionRow,
    lease: &Lease,
    tracker: &mut GapTracker,
    write_buf: &mut Vec<DeltaEvent>,
    notice: GapNotice,
    max_fetch_items: usize,
) -> Result<(), ClientError> {
    flush_write_buf(store, sub, lease, write_buf, tracker.last_applied_seq()).await;
    match notice.action {
        GapAction::PullDelta => {
            let caught = catch_up_delta(
                store,
                client,
                sub,
                &lease.lease_id,
                tracker.last_applied_seq(),
                Some(notice.missed_to_seq),
            )
            .await?;
            let ready = tracker.complete_delta(caught);
            for b in ready {
                write_buf.extend(b.events);
            }
            flush_write_buf(store, sub, lease, write_buf, tracker.last_applied_seq()).await;
        }
        GapAction::Reconcile => {
            let rec_seq = reconcile_peer_dedup(store, client, sub, max_fetch_items).await?;
            tracker.set_watermark(rec_seq);
        }
    }
    Ok(())
}

async fn flush_write_buf(
    store: &Store,
    sub: &SubscriptionRow,
    lease: &Lease,
    write_buf: &mut Vec<DeltaEvent>,
    watermark: u64,
) {
    if write_buf.is_empty() {
        return;
    }
    let drained = std::mem::take(write_buf);
    for ev in &drained {
        if let Err(error) = sync::apply_remote_event(store.pool(), &sub.peer_domain, ev).await {
            warn!(peer = %sub.peer_domain, seq = ev.seq, %error, "failed applying live event");
        }
    }
    let _ = sync::update_subscription_progress(
        store.pool(),
        &sub.peer_domain,
        "stream",
        Some(&lease.lease_id),
        &lease.granted_scopes,
        Some(lease.expires_at),
        watermark,
        false,
    )
    .await;
    debug!(peer = %sub.peer_domain, count = drained.len(), watermark, "flushed sync write batch");
}

/// Computes bounded exponential backoff (`2s, 4s, 8s, ..., 60s`).
#[must_use]
pub fn backoff_secs(attempt: u32) -> u64 {
    let shift = attempt.min(6);
    BACKOFF_BASE_SECS
        .saturating_mul(1u64 << shift)
        .min(BACKOFF_CAP_SECS)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn backoff_scales_exponentially_and_caps_at_60s() {
        assert_eq!(backoff_secs(0), 2);
        assert_eq!(backoff_secs(1), 4);
        assert_eq!(backoff_secs(3), 16);
        assert_eq!(backoff_secs(10), 60);
    }

    #[test]
    fn snapshot_item_maps_into_delta_event() {
        let item = serde_json::json!({
            "entity_uri": "https://a.example/statuses/1",
            "actor_uri": "https://a.example/users/alice",
            "origin_host": "a.example",
            "version": 4,
            "content": "hello",
        });
        let ev = snapshot_item_to_event(SyncScope::Statuses, "a.example", item).expect("event");
        assert_eq!(ev.entity_uri, "https://a.example/statuses/1");
        assert_eq!(ev.version, 4);
        assert_eq!(ev.origin_host, "a.example");
    }
}
