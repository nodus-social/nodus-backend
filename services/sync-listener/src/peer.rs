//! Per-peer supervisor task for `nodus-sync-listener`.
//!
//! Handles manifest discovery, Level 1 eventless dedup reconciliation
//! (`reconcile/buckets` -> `inventory` -> `fetch`), Level 2 lease creation/renewal,
//! cold-start `snapshot`, transport fallback ladder (`/session` -> `/stream` WS ->
//! `/stream` SSE -> HTTP `POST /delta`), live `GapTracker` + ACK/NACK windows,
//! credit-based flow control, `RelayGuard` validation, `payload_ref` batch fetches,
//! local write batching, heartbeat drift checks, and jittered exponential backoff.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

use chrono::Utc;
use futures_util::{SinkExt as _, StreamExt as _};
use nodus_server_sdk::sync::{
    build_bucket_digests, decode_ws_frame, diff_buckets, diff_inventory, BatchDecision,
    CompressionCodec, CreateLeaseRequest, CreditGrant, DeltaBatch, DeltaEvent, DeltaRequest,
    EntityKind, FetchItemRef, FetchRequest, FilterMode, GapAction, GapNotice, GapTracker,
    HeartbeatFrame, InventoryEntry, Lease, PatchLeaseRequest, ReconcileBucketsRequest,
    ReconcileInventoryRequest, RelayGuard, SnapshotRequest, StartFrom, SyncScope, TransportCaps,
    WsClientMessage, WsServerMessage, DEFAULT_BUCKET_COUNT, DEFAULT_MIN_COMPRESS_BYTES,
};
use nodus_server_store::sync::{self, SubscriptionRow};
use nodus_server_store::Store;
use tokio::sync::Notify;
use tokio_tungstenite::tungstenite::Message as WsMessage;
use tracing::{debug, info, warn};

use crate::client::{ClientError, SyncClient};
use crate::config::{ListenerConfig, StreamTransport};
use crate::sse::SseParser;

const MAX_WRITE_BATCH: usize = 50;
const WRITE_FLUSH_INTERVAL: Duration = Duration::from_millis(250);
const HEARTBEAT_DRIFT_GRACE: Duration = Duration::from_secs(30);
const BACKOFF_BASE_SECS: u64 = 2;
const BACKOFF_CAP_SECS: u64 = 60;
const MAX_NACK_RANGES: usize = 8;

/// Computes the ordered transport fallback ladder for `mode` given peer `caps`.
#[must_use]
pub fn transport_candidates(mode: StreamTransport, caps: &TransportCaps) -> Vec<StreamTransport> {
    match mode {
        StreamTransport::Auto => {
            let mut out = Vec::with_capacity(4);
            if caps.multiplexed_session && caps.websocket {
                out.push(StreamTransport::Session);
            }
            if caps.websocket {
                out.push(StreamTransport::WebSocket);
            }
            if caps.sse {
                out.push(StreamTransport::Sse);
            }
            out.push(StreamTransport::Poll);
            out
        }
        explicit => vec![explicit],
    }
}

/// Returns whether a connection/upgrade error should trigger fallback to the next transport.
#[must_use]
pub fn should_fallback_transport(err: &ClientError) -> bool {
    matches!(err, ClientError::Transport(_) | ClientError::Http { .. })
}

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

#[allow(clippy::too_many_lines)]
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
    let candidates = transport_candidates(config.transport, &manifest.transports);
    let mut last_err: Option<ClientError> = None;

    for (idx, transport) in candidates.iter().copied().enumerate() {
        let is_last = idx + 1 >= candidates.len();
        let outcome = match transport {
            StreamTransport::Session => {
                tail_session_ws(
                    store,
                    client,
                    config,
                    sub,
                    &lease,
                    &mut last_seq,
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
                    config,
                    sub,
                    &lease,
                    &mut last_seq,
                    renew_at,
                    manifest.policy.max_fetch_items,
                    reconcile_wake,
                )
                .await
            }
            StreamTransport::Sse => {
                tail_sse_stream(
                    store,
                    client,
                    config,
                    sub,
                    &lease,
                    &mut last_seq,
                    renew_at,
                    manifest.policy.max_fetch_items,
                    reconcile_wake,
                )
                .await
            }
            StreamTransport::Poll => {
                tail_poll_loop(
                    store,
                    client,
                    config,
                    sub,
                    &lease,
                    &mut last_seq,
                    renew_at,
                    manifest.policy.max_fetch_items,
                    reconcile_wake,
                )
                .await
            }
            StreamTransport::Auto => unreachable!("transport_candidates expands Auto"),
        };

        sub.last_applied_seq = i64::try_from(last_seq).unwrap_or(i64::MAX);
        match outcome {
            Ok(()) => return Ok(()),
            Err(err) if !is_last && should_fallback_transport(&err) => {
                warn!(
                    peer = %sub.peer_domain,
                    ?transport,
                    %err,
                    "sync transport failed; falling back to next candidate"
                );
                last_err = Some(err);
            }
            Err(err) => return Err(err),
        }
    }

    match last_err {
        Some(err) => Err(err),
        None => Ok(()),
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
                batch_window_ms: Some(config.batch_window_ms),
                payload_tier: Some(config.payload_tier),
                max_events_per_sec: config.max_events_per_sec,
                max_bytes_per_sec: config.max_bytes_per_sec,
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
        batch_window_ms: Some(config.batch_window_ms),
        suppress_ap_push: sub.suppress_ap_push && config.suppress_ap_push,
        start_from: if sub.last_applied_seq > 0 {
            StartFrom::Seq(u64::try_from(sub.last_applied_seq).unwrap_or(0))
        } else if sub.filter.mode == FilterMode::InstancePublic {
            StartFrom::Snapshot
        } else {
            StartFrom::Now
        },
        payload_tier: config.payload_tier,
        max_inline_bytes: None,
        max_events_per_sec: config.max_events_per_sec,
        max_bytes_per_sec: config.max_bytes_per_sec,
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
        payload_ref: None,
        relay: None,
        idempotency_key: None,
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

/// Maps each locally tracked entity to the last provider version seen for it.
fn local_inventory_versions(entries: &[InventoryEntry]) -> BTreeMap<(EntityKind, String), u64> {
    entries
        .iter()
        .map(|entry| ((entry.entity_kind, entry.entity_uri.clone()), entry.version))
        .collect()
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

        let local_versions = local_inventory_versions(&local_inv);
        let diff = diff_inventory(&local_inv, &remote_inv_resp.entries);
        for deleted in diff.to_delete {
            let Some(&known_version) =
                local_versions.get(&(deleted.entity_kind, deleted.entity_uri.clone()))
            else {
                continue;
            };
            let _ = sync::mark_remote_entity_inferred_deleted(
                store.pool(),
                &sub.peer_domain,
                deleted.entity_kind,
                &deleted.entity_uri,
                known_version,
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

#[allow(clippy::too_many_arguments)]
async fn tail_session_ws(
    store: &Store,
    client: &SyncClient,
    config: &ListenerConfig,
    sub: &mut SubscriptionRow,
    lease: &Lease,
    last_seq: &mut u64,
    renew_at: Instant,
    max_fetch_items: usize,
    reconcile_wake: &Arc<Notify>,
) -> Result<(), ClientError> {
    let ws = client.open_session_ws(&sub.base_url).await?;
    drive_ws_stream(
        ws,
        true,
        store,
        client,
        config,
        sub,
        lease,
        last_seq,
        renew_at,
        max_fetch_items,
        reconcile_wake,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
async fn tail_ws_stream(
    store: &Store,
    client: &SyncClient,
    config: &ListenerConfig,
    sub: &mut SubscriptionRow,
    lease: &Lease,
    last_seq: &mut u64,
    renew_at: Instant,
    max_fetch_items: usize,
    reconcile_wake: &Arc<Notify>,
) -> Result<(), ClientError> {
    let ws = client
        .open_ws_stream(&sub.base_url, &lease.lease_id, *last_seq)
        .await?;
    drive_ws_stream(
        ws,
        false,
        store,
        client,
        config,
        sub,
        lease,
        last_seq,
        renew_at,
        max_fetch_items,
        reconcile_wake,
    )
    .await
}

#[allow(clippy::too_many_arguments, clippy::too_many_lines)]
async fn drive_ws_stream(
    mut ws: tokio_tungstenite::WebSocketStream<
        tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>,
    >,
    is_session: bool,
    store: &Store,
    client: &SyncClient,
    config: &ListenerConfig,
    sub: &mut SubscriptionRow,
    lease: &Lease,
    last_seq: &mut u64,
    renew_at: Instant,
    max_fetch_items: usize,
    reconcile_wake: &Arc<Notify>,
) -> Result<(), ClientError> {
    let hello = WsClientMessage::Hello {
        encodings: vec![
            CompressionCodec::Zstd,
            CompressionCodec::Gzip,
            CompressionCodec::Identity,
        ],
        min_compress_bytes: DEFAULT_MIN_COMPRESS_BYTES,
    };
    send_ws_client_msg(&mut ws, &hello).await?;

    if is_session {
        let attach = WsClientMessage::AttachLease {
            lease_id: lease.lease_id.clone(),
            after_seq: *last_seq,
            credit_frames: config.credit_frames,
            credit_bytes: config.credit_bytes,
        };
        send_ws_client_msg(&mut ws, &attach).await?;
    }

    let mut tracker = GapTracker::new(*last_seq, 64);
    let mut relay_guard = RelayGuard::new(&config.domain, 1024);
    let mut write_buf: Vec<DeltaEvent> = Vec::with_capacity(MAX_WRITE_BATCH);
    let mut flush_tick = tokio::time::interval(WRITE_FLUSH_INTERVAL);
    let mut last_acked_seq = *last_seq;
    let mut pending_credit_frames: u64 = 0;
    let mut pending_credit_bytes: u64 = 0;
    let frame_replenish_threshold = (config.credit_frames / 2).max(1);
    let byte_replenish_threshold = (config.credit_bytes / 2).max(1_024);

    loop {
        if Instant::now() >= renew_at {
            flush_write_buf(
                store,
                client,
                sub,
                lease,
                &mut write_buf,
                &mut relay_guard,
                tracker.last_applied_seq(),
                max_fetch_items,
            )
            .await;
            let ack = WsClientMessage::AckWindow {
                ack: tracker.build_ack_window(&lease.lease_id, MAX_NACK_RANGES),
            };
            let _ = send_ws_client_msg(&mut ws, &ack).await;
            *last_seq = tracker.last_applied_seq();
            return Ok(());
        }
        tokio::select! {
            msg = ws.next() => {
                let Some(Ok(raw_msg)) = msg else {
                    flush_write_buf(
                        store,
                        client,
                        sub,
                        lease,
                        &mut write_buf,
                        &mut relay_guard,
                        tracker.last_applied_seq(),
                        max_fetch_items,
                    )
                    .await;
                    *last_seq = tracker.last_applied_seq();
                    return Ok(());
                };
                if matches!(raw_msg, WsMessage::Close(_)) {
                    flush_write_buf(
                        store,
                        client,
                        sub,
                        lease,
                        &mut write_buf,
                        &mut relay_guard,
                        tracker.last_applied_seq(),
                        max_fetch_items,
                    )
                    .await;
                    *last_seq = tracker.last_applied_seq();
                    return Ok(());
                }
                let Some(decoded) = decode_incoming_ws(raw_msg) else {
                    continue;
                };
                let frame = match decoded {
                    Ok(f) => f,
                    Err(err) => {
                        warn!(peer = %sub.peer_domain, %err, "failed decoding WS frame");
                        continue;
                    }
                };
                match frame {
                    WsServerMessage::Welcome { encoding, min_compress_bytes } => {
                        debug!(peer = %sub.peer_domain, ?encoding, min_compress_bytes, "WS codec negotiated");
                    }
                    WsServerMessage::LeaseAttached { lease_id, cursor_seq, head_seq } => {
                        debug!(peer = %sub.peer_domain, %lease_id, cursor_seq, head_seq, "WS session lease attached");
                    }
                    WsServerMessage::LeaseDetached { lease_id } => {
                        debug!(peer = %sub.peer_domain, %lease_id, "WS session lease detached");
                        flush_write_buf(
                            store,
                            client,
                            sub,
                            lease,
                            &mut write_buf,
                            &mut relay_guard,
                            tracker.last_applied_seq(),
                            max_fetch_items,
                        )
                        .await;
                        *last_seq = tracker.last_applied_seq();
                        return Ok(());
                    }
                    WsServerMessage::Batch { batch } => {
                        let wire_bytes = batch.wire_bytes.unwrap_or(128);
                        handle_live_batch(
                            store,
                            client,
                            sub,
                            lease,
                            &mut tracker,
                            &mut write_buf,
                            &mut relay_guard,
                            batch,
                            max_fetch_items,
                        )
                        .await?;
                        *last_seq = tracker.last_applied_seq();
                        if is_session {
                            pending_credit_frames = pending_credit_frames.saturating_add(1);
                            pending_credit_bytes = pending_credit_bytes.saturating_add(wire_bytes);
                            if pending_credit_frames >= frame_replenish_threshold
                                || pending_credit_bytes >= byte_replenish_threshold
                            {
                                let credit = WsClientMessage::Credit {
                                    grant: CreditGrant {
                                        lease_id: lease.lease_id.clone(),
                                        add_frames: pending_credit_frames,
                                        add_bytes: pending_credit_bytes,
                                        max_rate_events_per_sec: config.max_events_per_sec,
                                    },
                                };
                                send_ws_client_msg(&mut ws, &credit).await?;
                                pending_credit_frames = 0;
                                pending_credit_bytes = 0;
                            }
                        }
                    }
                    WsServerMessage::NackBatch { batch } => {
                        let wire_bytes = batch.wire_bytes.unwrap_or(128);
                        apply_nack_batch(
                            store,
                            client,
                            sub,
                            lease,
                            &mut tracker,
                            &mut write_buf,
                            &mut relay_guard,
                            batch,
                            max_fetch_items,
                        )
                        .await;
                        *last_seq = tracker.last_applied_seq();
                        if is_session {
                            pending_credit_frames = pending_credit_frames.saturating_add(1);
                            pending_credit_bytes = pending_credit_bytes.saturating_add(wire_bytes);
                        }
                    }
                    WsServerMessage::Paused { lease_id, head_seq, reason } => {
                        debug!(peer = %sub.peer_domain, %lease_id, head_seq, %reason, "WS lease paused; flushing and granting credit");
                        flush_write_buf(
                            store,
                            client,
                            sub,
                            lease,
                            &mut write_buf,
                            &mut relay_guard,
                            tracker.last_applied_seq(),
                            max_fetch_items,
                        )
                        .await;
                        *last_seq = tracker.last_applied_seq();
                        if is_session {
                            let credit = WsClientMessage::Credit {
                                grant: CreditGrant {
                                    lease_id: lease.lease_id.clone(),
                                    add_frames: config.credit_frames,
                                    add_bytes: config.credit_bytes,
                                    max_rate_events_per_sec: config.max_events_per_sec,
                                },
                            };
                            send_ws_client_msg(&mut ws, &credit).await?;
                            pending_credit_frames = 0;
                            pending_credit_bytes = 0;
                        }
                    }
                    WsServerMessage::Gap { notice } => {
                        handle_gap_notice(
                            store,
                            client,
                            sub,
                            lease,
                            &mut tracker,
                            &mut write_buf,
                            &mut relay_guard,
                            notice,
                            max_fetch_items,
                        )
                        .await?;
                        *last_seq = tracker.last_applied_seq();
                        let ack = WsClientMessage::AckWindow {
                            ack: tracker.build_ack_window(&lease.lease_id, MAX_NACK_RANGES),
                        };
                        send_ws_client_msg(&mut ws, &ack).await?;
                        last_acked_seq = tracker.last_applied_seq();
                    }
                    WsServerMessage::Heartbeat { .. } | WsServerMessage::Pong { .. } => {}
                    WsServerMessage::Error { error } => {
                        warn!(peer = %sub.peer_domain, ?error.code, %error.error, "WS server error");
                        *last_seq = tracker.last_applied_seq();
                        return Ok(());
                    }
                }
            }
            _ = flush_tick.tick() => {
                if !write_buf.is_empty() {
                    flush_write_buf(
                        store,
                        client,
                        sub,
                        lease,
                        &mut write_buf,
                        &mut relay_guard,
                        tracker.last_applied_seq(),
                        max_fetch_items,
                    )
                    .await;
                }
                let ack = tracker.build_ack_window(&lease.lease_id, MAX_NACK_RANGES);
                if ack.ack_through_seq > last_acked_seq || !ack.nack_ranges.is_empty() {
                    last_acked_seq = ack.ack_through_seq;
                    *last_seq = ack.ack_through_seq;
                    let msg = WsClientMessage::AckWindow { ack };
                    let _ = send_ws_client_msg(&mut ws, &msg).await;
                }
            }
            () = reconcile_wake.notified() => {
                flush_write_buf(
                    store,
                    client,
                    sub,
                    lease,
                    &mut write_buf,
                    &mut relay_guard,
                    tracker.last_applied_seq(),
                    max_fetch_items,
                )
                .await;
                let rec_seq = reconcile_peer_dedup(store, client, sub, max_fetch_items).await?;
                tracker.set_watermark(rec_seq);
                *last_seq = rec_seq;
            }
        }
    }
}

/// Decodes an incoming WebSocket text or tagged binary frame into a [`WsServerMessage`].
fn decode_incoming_ws(msg: WsMessage) -> Option<Result<WsServerMessage, String>> {
    match msg {
        WsMessage::Text(text) => {
            Some(serde_json::from_str::<WsServerMessage>(&text).map_err(|e| e.to_string()))
        }
        WsMessage::Binary(bin) => {
            let (_, raw) = match decode_ws_frame(&bin) {
                Ok(pair) => pair,
                Err(e) => return Some(Err(e.to_string())),
            };
            Some(serde_json::from_slice::<WsServerMessage>(&raw).map_err(|e| e.to_string()))
        }
        _ => None,
    }
}

async fn send_ws_client_msg(
    ws: &mut tokio_tungstenite::WebSocketStream<
        tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>,
    >,
    msg: &WsClientMessage,
) -> Result<(), ClientError> {
    let text = serde_json::to_string(msg).map_err(|e| ClientError::Transport(e.to_string()))?;
    ws.send(WsMessage::Text(text.into()))
        .await
        .map_err(|e| ClientError::Transport(e.to_string()))
}

#[allow(clippy::too_many_arguments, clippy::too_many_lines)]
async fn tail_sse_stream(
    store: &Store,
    client: &SyncClient,
    config: &ListenerConfig,
    sub: &mut SubscriptionRow,
    lease: &Lease,
    last_seq: &mut u64,
    renew_at: Instant,
    max_fetch_items: usize,
    reconcile_wake: &Arc<Notify>,
) -> Result<(), ClientError> {
    let resp = client
        .open_sse_stream(&sub.base_url, &lease.lease_id, *last_seq)
        .await?;
    let mut bytes_stream = resp.bytes_stream();
    let mut parser = SseParser::new();
    let mut tracker = GapTracker::new(*last_seq, 64);
    let mut relay_guard = RelayGuard::new(&config.domain, 1024);
    let mut write_buf: Vec<DeltaEvent> = Vec::with_capacity(MAX_WRITE_BATCH);
    let mut flush_tick = tokio::time::interval(WRITE_FLUSH_INTERVAL);
    let mut drift_since: Option<Instant> = None;
    let mut last_acked_seq = *last_seq;

    loop {
        if Instant::now() >= renew_at {
            flush_write_buf(
                store,
                client,
                sub,
                lease,
                &mut write_buf,
                &mut relay_guard,
                tracker.last_applied_seq(),
                max_fetch_items,
            )
            .await;
            let _ = send_sse_ack_window(
                store,
                client,
                sub,
                lease,
                &mut tracker,
                &mut write_buf,
                &mut relay_guard,
                max_fetch_items,
            )
            .await;
            *last_seq = tracker.last_applied_seq();
            return Ok(());
        }
        tokio::select! {
            chunk = bytes_stream.next() => {
                let Some(chunk) = chunk else {
                    flush_write_buf(
                        store,
                        client,
                        sub,
                        lease,
                        &mut write_buf,
                        &mut relay_guard,
                        tracker.last_applied_seq(),
                        max_fetch_items,
                    )
                    .await;
                    *last_seq = tracker.last_applied_seq();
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
                                    &mut relay_guard,
                                    batch,
                                    max_fetch_items,
                                )
                                .await?;
                                *last_seq = tracker.last_applied_seq();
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
                                    &mut relay_guard,
                                    notice,
                                    max_fetch_items,
                                )
                                .await?;
                                send_sse_ack_window(
                                    store,
                                    client,
                                    sub,
                                    lease,
                                    &mut tracker,
                                    &mut write_buf,
                                    &mut relay_guard,
                                    max_fetch_items,
                                )
                                .await?;
                                last_acked_seq = tracker.last_applied_seq();
                                *last_seq = last_acked_seq;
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
                                        *last_seq = caught;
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
                    flush_write_buf(
                        store,
                        client,
                        sub,
                        lease,
                        &mut write_buf,
                        &mut relay_guard,
                        tracker.last_applied_seq(),
                        max_fetch_items,
                    )
                    .await;
                }
                if tracker.last_applied_seq() > last_acked_seq || tracker.buffered_len() > 0 {
                    send_sse_ack_window(
                        store,
                        client,
                        sub,
                        lease,
                        &mut tracker,
                        &mut write_buf,
                        &mut relay_guard,
                        max_fetch_items,
                    )
                    .await?;
                    last_acked_seq = tracker.last_applied_seq();
                    *last_seq = last_acked_seq;
                }
            }
            () = reconcile_wake.notified() => {
                flush_write_buf(
                    store,
                    client,
                    sub,
                    lease,
                    &mut write_buf,
                    &mut relay_guard,
                    tracker.last_applied_seq(),
                    max_fetch_items,
                )
                .await;
                let rec_seq = reconcile_peer_dedup(store, client, sub, max_fetch_items).await?;
                tracker.set_watermark(rec_seq);
                *last_seq = rec_seq;
            }
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn tail_poll_loop(
    store: &Store,
    client: &SyncClient,
    config: &ListenerConfig,
    sub: &mut SubscriptionRow,
    lease: &Lease,
    last_seq: &mut u64,
    renew_at: Instant,
    max_fetch_items: usize,
    reconcile_wake: &Arc<Notify>,
) -> Result<(), ClientError> {
    let poll_interval = Duration::from_millis(config.batch_window_ms.clamp(250, 5_000));
    loop {
        if Instant::now() >= renew_at {
            return Ok(());
        }
        match catch_up_delta(store, client, sub, &lease.lease_id, *last_seq, None).await {
            Ok(new_seq) => {
                if new_seq > *last_seq {
                    *last_seq = new_seq;
                    let _ = sync::update_subscription_progress(
                        store.pool(),
                        &sub.peer_domain,
                        "poll",
                        Some(&lease.lease_id),
                        &lease.granted_scopes,
                        Some(lease.expires_at),
                        new_seq,
                        false,
                    )
                    .await;
                }
            }
            Err(ClientError::CursorExpired { .. }) => {
                let rec_seq = reconcile_peer_dedup(store, client, sub, max_fetch_items).await?;
                *last_seq =
                    catch_up_delta(store, client, sub, &lease.lease_id, rec_seq, None).await?;
            }
            Err(ClientError::LeaseExpired) => {
                sub.lease_id = None;
                return Ok(());
            }
            Err(err) => return Err(err),
        }
        tokio::select! {
            () = tokio::time::sleep(poll_interval) => {}
            () = reconcile_wake.notified() => {
                let rec_seq = reconcile_peer_dedup(store, client, sub, max_fetch_items).await?;
                *last_seq = rec_seq;
            }
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn send_sse_ack_window(
    store: &Store,
    client: &SyncClient,
    sub: &SubscriptionRow,
    lease: &Lease,
    tracker: &mut GapTracker,
    write_buf: &mut Vec<DeltaEvent>,
    relay_guard: &mut RelayGuard,
    max_fetch_items: usize,
) -> Result<(), ClientError> {
    let ack = tracker.build_ack_window(&lease.lease_id, MAX_NACK_RANGES);
    match client.ack_window(&sub.base_url, &ack).await {
        Ok(resp) => {
            for batch in resp.nack_batches {
                apply_nack_batch(
                    store,
                    client,
                    sub,
                    lease,
                    tracker,
                    write_buf,
                    relay_guard,
                    batch,
                    max_fetch_items,
                )
                .await;
            }
            if let Some(gap) = resp.gap {
                if gap.action == GapAction::Reconcile {
                    let rec_seq = reconcile_peer_dedup(store, client, sub, max_fetch_items).await?;
                    tracker.set_watermark(rec_seq);
                }
            }
            Ok(())
        }
        Err(ClientError::LeaseExpired) => Err(ClientError::LeaseExpired),
        Err(ClientError::Http {
            status: reqwest::StatusCode::NOT_FOUND | reqwest::StatusCode::METHOD_NOT_ALLOWED,
            ..
        }) => Ok(()),
        Err(err) => {
            debug!(peer = %sub.peer_domain, %err, "SSE ack_window failed");
            Ok(())
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn apply_nack_batch(
    store: &Store,
    client: &SyncClient,
    sub: &SubscriptionRow,
    lease: &Lease,
    tracker: &mut GapTracker,
    write_buf: &mut Vec<DeltaEvent>,
    relay_guard: &mut RelayGuard,
    batch: DeltaBatch,
    max_fetch_items: usize,
) {
    let to_seq = batch.to_seq;
    write_buf.extend(batch.events);
    let ready = tracker.complete_delta(to_seq);
    for b in ready {
        write_buf.extend(b.events);
    }
    flush_write_buf(
        store,
        client,
        sub,
        lease,
        write_buf,
        relay_guard,
        tracker.last_applied_seq(),
        max_fetch_items,
    )
    .await;
}

#[allow(clippy::too_many_arguments)]
async fn handle_live_batch(
    store: &Store,
    client: &SyncClient,
    sub: &SubscriptionRow,
    lease: &Lease,
    tracker: &mut GapTracker,
    write_buf: &mut Vec<DeltaEvent>,
    relay_guard: &mut RelayGuard,
    batch: DeltaBatch,
    max_fetch_items: usize,
) -> Result<(), ClientError> {
    match tracker.on_batch(batch) {
        BatchDecision::AlreadyApplied => {}
        BatchDecision::ApplyNow(b) => {
            write_buf.extend(b.events);
            if write_buf.len() >= MAX_WRITE_BATCH {
                flush_write_buf(
                    store,
                    client,
                    sub,
                    lease,
                    write_buf,
                    relay_guard,
                    tracker.last_applied_seq(),
                    max_fetch_items,
                )
                .await;
            }
        }
        BatchDecision::NeedDelta {
            after_seq,
            up_to_seq,
        } => {
            flush_write_buf(
                store,
                client,
                sub,
                lease,
                write_buf,
                relay_guard,
                after_seq,
                max_fetch_items,
            )
            .await;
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
            flush_write_buf(
                store,
                client,
                sub,
                lease,
                write_buf,
                relay_guard,
                tracker.last_applied_seq(),
                max_fetch_items,
            )
            .await;
        }
        BatchDecision::BufferOverflowReconcile => {
            flush_write_buf(
                store,
                client,
                sub,
                lease,
                write_buf,
                relay_guard,
                tracker.last_applied_seq(),
                max_fetch_items,
            )
            .await;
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
    relay_guard: &mut RelayGuard,
    notice: GapNotice,
    max_fetch_items: usize,
) -> Result<(), ClientError> {
    flush_write_buf(
        store,
        client,
        sub,
        lease,
        write_buf,
        relay_guard,
        tracker.last_applied_seq(),
        max_fetch_items,
    )
    .await;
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
            flush_write_buf(
                store,
                client,
                sub,
                lease,
                write_buf,
                relay_guard,
                tracker.last_applied_seq(),
                max_fetch_items,
            )
            .await;
        }
        GapAction::Reconcile => {
            let rec_seq = reconcile_peer_dedup(store, client, sub, max_fetch_items).await?;
            tracker.set_watermark(rec_seq);
        }
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
async fn flush_write_buf(
    store: &Store,
    client: &SyncClient,
    sub: &SubscriptionRow,
    lease: &Lease,
    write_buf: &mut Vec<DeltaEvent>,
    relay_guard: &mut RelayGuard,
    watermark: u64,
    max_fetch_items: usize,
) {
    if write_buf.is_empty() {
        return;
    }
    let drained = std::mem::take(write_buf);
    let count = drained.len();
    let now = Utc::now();
    let mut ref_batches: BTreeMap<(String, String), Vec<FetchItemRef>> = BTreeMap::new();

    for ev in &drained {
        if let Some(ref relay) = ev.relay {
            if !relay_guard.accept_and_mark(relay, now) {
                debug!(
                    peer = %sub.peer_domain,
                    origin = %ev.origin_host,
                    uri = %ev.entity_uri,
                    "dropped relayed event rejected by RelayGuard"
                );
                continue;
            }
        }
        if ev.payload.is_null() && ev.payload_ref.is_some() {
            let origin_host = ev.origin_host.to_ascii_lowercase();
            let base_url = if origin_host.eq_ignore_ascii_case(&sub.peer_domain) {
                sub.base_url.clone()
            } else {
                format!("https://{origin_host}")
            };
            ref_batches
                .entry((origin_host, base_url))
                .or_default()
                .push(FetchItemRef {
                    entity_kind: ev.entity_kind,
                    entity_uri: ev.entity_uri.clone(),
                });
            continue;
        }
        if let Err(error) = sync::apply_remote_event(store.pool(), &sub.peer_domain, ev).await {
            warn!(peer = %sub.peer_domain, seq = ev.seq, %error, "failed applying live event");
        }
    }

    let chunk_size = max_fetch_items.clamp(1, 100);
    for ((origin_host, base_url), items) in ref_batches {
        for chunk in items.chunks(chunk_size) {
            match client
                .fetch_entities(
                    &base_url,
                    &FetchRequest {
                        items: chunk.to_vec(),
                    },
                )
                .await
            {
                Ok(resp) => {
                    for entity in resp.entities {
                        if let Err(error) =
                            sync::apply_remote_entity(store.pool(), &origin_host, &entity).await
                        {
                            warn!(origin = %origin_host, uri = %entity.entity_uri, %error, "failed applying fetched payload_ref entity");
                        }
                    }
                }
                Err(error) => {
                    warn!(origin = %origin_host, count = chunk.len(), %error, "failed batch-fetching payload_ref entities from origin");
                }
            }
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
    debug!(peer = %sub.peer_domain, count, watermark, "flushed sync write batch");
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
    use nodus_server_sdk::sync::encode_ws_frame;

    #[test]
    fn backoff_scales_exponentially_and_caps_at_60s() {
        assert_eq!(backoff_secs(0), 2);
        assert_eq!(backoff_secs(1), 4);
        assert_eq!(backoff_secs(3), 16);
        assert_eq!(backoff_secs(10), 60);
    }

    #[test]
    fn inferred_delete_uses_each_local_entry_provider_version() {
        let entries = vec![
            InventoryEntry {
                entity_kind: EntityKind::Status,
                entity_uri: "https://a.example/statuses/1".to_owned(),
                version: 5,
            },
            InventoryEntry {
                entity_kind: EntityKind::Account,
                entity_uri: "https://a.example/users/alice".to_owned(),
                version: 9,
            },
        ];
        let versions = local_inventory_versions(&entries);
        assert_eq!(
            versions
                .get(&(
                    EntityKind::Status,
                    "https://a.example/statuses/1".to_owned()
                ))
                .copied(),
            Some(5)
        );
        assert_eq!(
            versions
                .get(&(
                    EntityKind::Account,
                    "https://a.example/users/alice".to_owned()
                ))
                .copied(),
            Some(9)
        );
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
        assert!(ev.payload_ref.is_none());
        assert!(ev.relay.is_none());
        assert!(ev.idempotency_key.is_none());
    }

    #[test]
    fn transport_fallback_ladder_respects_peer_capabilities() {
        let full_caps = TransportCaps::default();
        assert_eq!(
            transport_candidates(StreamTransport::Auto, &full_caps),
            vec![
                StreamTransport::Session,
                StreamTransport::WebSocket,
                StreamTransport::Sse,
                StreamTransport::Poll,
            ]
        );

        let no_mux = TransportCaps {
            multiplexed_session: false,
            ..TransportCaps::default()
        };
        assert_eq!(
            transport_candidates(StreamTransport::Auto, &no_mux),
            vec![
                StreamTransport::WebSocket,
                StreamTransport::Sse,
                StreamTransport::Poll,
            ]
        );

        let sse_only = TransportCaps {
            multiplexed_session: false,
            websocket: false,
            sse: true,
            ..TransportCaps::default()
        };
        assert_eq!(
            transport_candidates(StreamTransport::Auto, &sse_only),
            vec![StreamTransport::Sse, StreamTransport::Poll]
        );

        assert_eq!(
            transport_candidates(StreamTransport::Sse, &full_caps),
            vec![StreamTransport::Sse]
        );
    }

    #[test]
    fn fallback_skips_backoff_and_lease_errors() {
        assert!(should_fallback_transport(&ClientError::Transport(
            "upgrade failed".to_owned()
        )));
        assert!(should_fallback_transport(&ClientError::Http {
            status: reqwest::StatusCode::NOT_FOUND,
            message: "not found".to_owned(),
        }));
        assert!(!should_fallback_transport(&ClientError::Backoff {
            retry_after_secs: 60
        }));
        assert!(!should_fallback_transport(&ClientError::LeaseExpired));
        assert!(!should_fallback_transport(&ClientError::CursorExpired {
            floor: 1,
            head: 10
        }));
    }

    #[test]
    fn decode_incoming_ws_handles_text_and_compressed_binary_frames() {
        let msg = WsServerMessage::LeaseAttached {
            lease_id: "nsp_test".to_owned(),
            cursor_seq: 12,
            head_seq: 20,
        };
        let raw = serde_json::to_vec(&msg).expect("serialize");
        let text_decoded = decode_incoming_ws(WsMessage::Text(
            String::from_utf8(raw.clone()).expect("utf8").into(),
        ))
        .expect("some")
        .expect("ok");
        assert_eq!(text_decoded, msg);

        for codec in [CompressionCodec::Zstd, CompressionCodec::Gzip] {
            let (_, framed) = encode_ws_frame(&raw, codec, 1).expect("encode");
            let bin_decoded = decode_incoming_ws(WsMessage::Binary(framed.into()))
                .expect("some")
                .expect("ok");
            assert_eq!(bin_decoded, msg);
        }
    }
}
