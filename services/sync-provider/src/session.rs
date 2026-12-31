//! Multiplexed multi-lease session handler with live coalesced batching, credit-based
//! backpressure isolation (`INV-SYNC-04`), deterministic ACK windows / selective NACK
//! retransmission (`INV-SYNC-05`), negotiated frame compression (`zstd` / `gzip`), payload
//! tiers, and loop-free relay guards (`INV-SYNC-06`).

use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::{Duration, Instant};

use axum::extract::ws::{Message, WebSocket};
use chrono::Utc;
use nodus_server_sdk::sync::{
    apply_payload_tier, decode_ws_frame, encode_ws_frame, negotiate_codec, AckWindowRequest,
    AckWindowResponse, CompressionCodec, CreditBucket, DeltaBatch, DeltaEvent, GapAction,
    GapNotice, HeartbeatFrame, LiveBatcher, PayloadTier, RelayGuard, SyncErrorBody, SyncErrorCode,
    SyncFilter, SyncScope, WsClientMessage, WsServerMessage, DEFAULT_MIN_COMPRESS_BYTES,
};
use nodus_server_store::sync::{self, LeaseRow};
use nodus_server_store::Store;
use tokio::sync::mpsc;

use crate::config::ProviderConfig;
use crate::hub::{HubMsg, SubId, SyncHub};

const SUPPORTED_CODECS: [CompressionCodec; 3] = [
    CompressionCodec::Zstd,
    CompressionCodec::Gzip,
    CompressionCodec::Identity,
];

/// State for one lease attached to a multiplexed WebSocket session.
struct AttachedLease {
    sub_id: SubId,
    rx: mpsc::Receiver<HubMsg>,
    scopes: HashSet<SyncScope>,
    filter: SyncFilter,
    payload_tier: PayloadTier,
    max_inline_bytes: usize,
    batcher: LiveBatcher,
    credits: CreditBucket,
    relay_guard: RelayGuard,
    last_emitted_seq: u64,
    pending_drain: bool,
    ready_queue: Vec<DeltaBatch>,
}

/// Runs a multiplexed multi-lease NSP v1 session (`GET /federation/sync/v1/session`).
#[allow(clippy::too_many_lines)]
pub async fn handle_session(
    mut socket: WebSocket,
    store: Store,
    hub: SyncHub,
    config: Arc<ProviderConfig>,
    peer_domain: String,
) {
    let mut codec = CompressionCodec::Identity;
    let mut min_compress_bytes = DEFAULT_MIN_COMPRESS_BYTES;
    let mut leases: HashMap<String, AttachedLease> = HashMap::new();
    let mut heartbeat = tokio::time::interval(Duration::from_secs(15));
    let mut batch_tick = tokio::time::interval(Duration::from_millis(50));

    loop {
        tokio::select! {
            _ = heartbeat.tick() => {
                let fallback = leases
                    .values()
                    .map(|l| l.last_emitted_seq)
                    .max()
                    .unwrap_or(0);
                let (_, head) = sync::log_bounds(store.pool()).await.unwrap_or((0, fallback));
                let frame = WsServerMessage::Heartbeat {
                    heartbeat: HeartbeatFrame {
                        head_seq: head,
                        ts: Utc::now(),
                    },
                };
                if send_ws_frame(&mut socket, &frame, codec, min_compress_bytes).await.is_err() {
                    break;
                }
            }
            _ = batch_tick.tick() => {
                let now = Instant::now();
                let mut closed = Vec::new();
                for (lease_id, attached) in &mut leases {
                    // Drain hub messages without blocking sibling leases.
                    while let Ok(msg) = attached.rx.try_recv() {
                        match msg {
                            HubMsg::Event { raw_json, .. } => {
                                if let Ok(ev) = serde_json::from_str::<DeltaEvent>(&raw_json) {
                                    if !accept_relay_if_present(&mut attached.relay_guard, &ev) {
                                        continue;
                                    }
                                    let shaped = apply_payload_tier(
                                        ev,
                                        attached.payload_tier,
                                        attached.max_inline_bytes,
                                    );
                                    let est_bytes = serde_json::to_vec(&shaped)
                                        .map_or(128, |b| b.len());
                                    if let Some(batch) = attached.batcher.push(shaped, est_bytes, now) {
                                        attached.ready_queue.push(batch);
                                    }
                                }
                            }
                            HubMsg::Gap { missed_from_seq, missed_to_seq } => {
                                let (floor, head) = sync::log_bounds(store.pool()).await.unwrap_or((0, 0));
                                let action = gap_action_for_missed(missed_from_seq, floor);
                                let frame = WsServerMessage::Gap {
                                    notice: GapNotice {
                                        missed_from_seq,
                                        missed_to_seq,
                                        action,
                                        log_floor_seq: floor,
                                        head_seq: head,
                                    },
                                };
                                if send_ws_frame(&mut socket, &frame, codec, min_compress_bytes).await.is_err() {
                                    closed.push(lease_id.clone());
                                    break;
                                }
                            }
                        }
                    }

                    // Flush expired batch window.
                    if let Some(remaining) = attached.batcher.time_until_flush(now) {
                        if remaining.is_zero() {
                            if let Some(batch) = attached.batcher.flush() {
                                attached.ready_queue.push(batch);
                            }
                        }
                    }

                    // If credits were replenished after a pause, pull missed events from Postgres.
                    if attached.pending_drain && !attached.credits.is_paused() {
                        let queued_high = attached
                            .ready_queue
                            .iter()
                            .map(|b| b.to_seq)
                            .max()
                            .unwrap_or(attached.last_emitted_seq);
                        let (_, head) = sync::log_bounds(store.pool())
                            .await
                            .unwrap_or((0, queued_high));
                        if head > queued_high {
                            let from = queued_high.saturating_add(1);
                            let limit = i64::try_from(config.policy.max_batch_events).unwrap_or(100);
                            if let Ok(events) = sync::fetch_events_range(
                                store.pool(),
                                &attached.scopes,
                                &attached.filter,
                                &config.domain,
                                from,
                                head,
                                limit,
                            )
                            .await
                            {
                                let shaped: Vec<DeltaEvent> = events
                                    .into_iter()
                                    .filter(|ev| accept_relay_if_present(&mut attached.relay_guard, ev))
                                    .map(|ev| {
                                        apply_payload_tier(
                                            ev,
                                            attached.payload_tier,
                                            attached.max_inline_bytes,
                                        )
                                    })
                                    .collect();
                                if !shaped.is_empty() {
                                    let to_seq = shaped.last().map_or(head, |e| e.seq);
                                    let from_seq = shaped.first().map_or(from, |e| e.seq);
                                    attached.batcher.set_prev_to_seq(to_seq);
                                    attached.ready_queue.push(DeltaBatch {
                                        lease_id: lease_id.clone(),
                                        from_seq,
                                        to_seq,
                                        prev_to_seq: queued_high,
                                        coalesced: false,
                                        encoding: None,
                                        wire_bytes: None,
                                        events: shaped,
                                    });
                                }
                            }
                        }
                        attached.pending_drain = false;
                    }

                    // Emit queued batches only while credits and pacing allow (`INV-SYNC-04`).
                    while let Some(next_batch) = attached.ready_queue.first() {
                        let event_count = next_batch.events.len();
                        let wire_bytes = serde_json::to_vec(next_batch)
                            .map_or(128, |b| b.len() as u64);
                        if !attached.credits.can_send(event_count, wire_bytes, now) {
                            if attached.credits.take_pause_notification() {
                                attached.pending_drain = true;
                                let (_, head) = sync::log_bounds(store.pool())
                                    .await
                                    .unwrap_or((0, attached.last_emitted_seq));
                                let paused = WsServerMessage::Paused {
                                    lease_id: lease_id.clone(),
                                    head_seq: head,
                                    reason: "credits_exhausted".to_owned(),
                                };
                                if send_ws_frame(&mut socket, &paused, codec, min_compress_bytes)
                                    .await
                                    .is_err()
                                {
                                    closed.push(lease_id.clone());
                                }
                            }
                            break;
                        }
                        let mut batch = attached.ready_queue.remove(0);
                        attached.last_emitted_seq = attached.last_emitted_seq.max(batch.to_seq);
                        batch.encoding = Some(codec);
                        batch.wire_bytes = Some(wire_bytes);
                        let frame = WsServerMessage::Batch { batch };
                        if let Ok(actual_bytes) = send_ws_frame(&mut socket, &frame, codec, min_compress_bytes).await {
                            attached.credits.consume(event_count, actual_bytes as u64, now);
                        } else {
                            closed.push(lease_id.clone());
                            break;
                        }
                    }
                }
                for id in closed {
                    if let Some(removed) = leases.remove(&id) {
                        hub.unregister(removed.sub_id).await;
                    }
                }
            }
            incoming = socket.recv() => {
                let text = match incoming {
                    Some(Ok(Message::Text(text))) => text.to_string(),
                    Some(Ok(Message::Binary(bin))) => {
                        match decode_ws_frame(&bin) {
                            Ok((_, raw)) => match String::from_utf8(raw) {
                                Ok(s) => s,
                                Err(_) => continue,
                            },
                            Err(err) => {
                                let frame = WsServerMessage::Error {
                                    error: SyncErrorBody::new(
                                        SyncErrorCode::InvalidRequest,
                                        err.to_string(),
                                    ),
                                };
                                let _ = send_ws_frame(&mut socket, &frame, codec, min_compress_bytes).await;
                                continue;
                            }
                        }
                    }
                    Some(Ok(Message::Close(_)) | Err(_)) | None => break,
                    _ => continue,
                };
                let Ok(cmd) = serde_json::from_str::<WsClientMessage>(&text) else {
                    continue;
                };
                match cmd {
                    WsClientMessage::Hello {
                        encodings,
                        min_compress_bytes: requested_min,
                    } => {
                        codec = negotiate_codec(&encodings, &SUPPORTED_CODECS);
                        min_compress_bytes = requested_min.max(128);
                        let welcome = WsServerMessage::Welcome {
                            encoding: codec,
                            min_compress_bytes,
                        };
                        if send_ws_frame(&mut socket, &welcome, CompressionCodec::Identity, min_compress_bytes)
                            .await
                            .is_err()
                        {
                            break;
                        }
                    }
                    WsClientMessage::AttachLease {
                        lease_id,
                        after_seq,
                        credit_frames,
                        credit_bytes,
                    } => {
                        if let Some(existing) = leases.remove(&lease_id) {
                            hub.unregister(existing.sub_id).await;
                        }
                        let lease = match load_owned_lease_row(&store, &lease_id, &peer_domain).await {
                            Ok(row) => row,
                            Err(err) => {
                                let frame = WsServerMessage::Error { error: err };
                                let _ = send_ws_frame(&mut socket, &frame, codec, min_compress_bytes).await;
                                continue;
                            }
                        };
                        let scopes: HashSet<SyncScope> = lease
                            .granted_scopes
                            .iter()
                            .filter_map(|s| SyncScope::parse_str(s))
                            .collect();
                        let Some((sub_id, rx)) = hub
                            .register(
                                peer_domain.clone(),
                                scopes.clone(),
                                lease.filter.clone(),
                                config.policy.max_active_streams_per_peer
                                    + config.policy.max_active_leases_per_peer,
                            )
                            .await
                        else {
                            let frame = WsServerMessage::Error {
                                error: SyncErrorBody::new(
                                    SyncErrorCode::StreamLimitReached,
                                    "maximum active streams per peer reached",
                                ),
                            };
                            let _ = send_ws_frame(&mut socket, &frame, codec, min_compress_bytes).await;
                            continue;
                        };
                        let init_frames = if credit_frames == 0 {
                            config.policy.default_credit_frames
                        } else {
                            credit_frames
                        };
                        let init_bytes = if credit_bytes == 0 {
                            config.policy.default_credit_bytes
                        } else {
                            credit_bytes
                        };
                        let payload_tier = PayloadTier::parse_str(&lease.payload_tier).unwrap_or_default();
                        let max_inline_bytes = usize::try_from(lease.max_inline_bytes.max(0))
                            .unwrap_or_else(|_| {
                                usize::try_from(config.policy.max_inline_bytes).unwrap_or(16_384)
                            });
                        let now = Instant::now();
                        let attached = AttachedLease {
                            sub_id,
                            rx,
                            scopes,
                            filter: lease.filter.clone(),
                            payload_tier,
                            max_inline_bytes,
                            batcher: LiveBatcher::new(
                                lease.id.clone(),
                                u64::try_from(lease.batch_window_ms.max(0)).unwrap_or(0),
                                usize::try_from(config.policy.max_batch_events).unwrap_or(100),
                                usize::try_from(config.policy.max_batch_bytes).unwrap_or(262_144),
                                after_seq,
                            ),
                            credits: CreditBucket::new(
                                init_frames,
                                init_bytes,
                                lease.max_events_per_sec.and_then(|v| u64::try_from(v).ok()),
                                lease.max_bytes_per_sec.and_then(|v| u64::try_from(v).ok()),
                                now,
                            ),
                            relay_guard: RelayGuard::new(&config.domain, 1024),
                            last_emitted_seq: after_seq,
                            pending_drain: false,
                            ready_queue: Vec::new(),
                        };
                        leases.insert(lease.id.clone(), attached);
                        let (_, head) = sync::log_bounds(store.pool()).await.unwrap_or((0, after_seq));
                        let frame = WsServerMessage::LeaseAttached {
                            lease_id: lease.id,
                            cursor_seq: u64::try_from(lease.cursor_seq.max(0)).unwrap_or(0),
                            head_seq: head,
                        };
                        if send_ws_frame(&mut socket, &frame, codec, min_compress_bytes).await.is_err() {
                            break;
                        }
                    }
                    WsClientMessage::DetachLease { lease_id } => {
                        if let Some(removed) = leases.remove(&lease_id) {
                            hub.unregister(removed.sub_id).await;
                        }
                        let frame = WsServerMessage::LeaseDetached { lease_id };
                        if send_ws_frame(&mut socket, &frame, codec, min_compress_bytes).await.is_err() {
                            break;
                        }
                    }
                    WsClientMessage::Credit { grant } => {
                        if let Some(attached) = leases.get_mut(&grant.lease_id) {
                            attached.credits.grant(
                                grant.add_frames,
                                grant.add_bytes,
                                grant.max_rate_events_per_sec,
                            );
                        }
                    }
                    WsClientMessage::AckWindow { ack } => {
                        if let Some(attached) = leases.get_mut(&ack.lease_id) {
                            let resp = process_ack_window(
                                &store,
                                &config,
                                &ack,
                                &attached.scopes,
                                &attached.filter,
                                attached.payload_tier,
                                attached.max_inline_bytes,
                            )
                            .await;
                            if let Some(gap) = resp.gap {
                                let frame = WsServerMessage::Gap { notice: gap };
                                if send_ws_frame(&mut socket, &frame, codec, min_compress_bytes)
                                    .await
                                    .is_err()
                                {
                                    break;
                                }
                            }
                            for batch in resp.nack_batches {
                                let frame = WsServerMessage::NackBatch { batch };
                                if send_ws_frame(&mut socket, &frame, codec, min_compress_bytes)
                                    .await
                                    .is_err()
                                {
                                    break;
                                }
                            }
                        }
                    }
                    WsClientMessage::Ack { seq } => {
                        for id in leases.keys() {
                            let _ = sync::touch_lease_cursor(store.pool(), id, seq).await;
                        }
                    }
                    WsClientMessage::Ping { ts } => {
                        let pong = WsServerMessage::Pong { ts };
                        if send_ws_frame(&mut socket, &pong, codec, min_compress_bytes).await.is_err() {
                            break;
                        }
                    }
                    WsClientMessage::PatchFilter { filter } => {
                        for attached in leases.values_mut() {
                            attached.filter = filter.clone();
                            hub.update_filter(attached.sub_id, filter.clone()).await;
                        }
                    }
                }
            }
        }
    }

    for (_, attached) in leases {
        hub.unregister(attached.sub_id).await;
    }
}

/// Validates and applies an [`AckWindowRequest`], returning updated cursor and selective NACK batches.
pub async fn process_ack_window<S: std::hash::BuildHasher>(
    store: &Store,
    config: &ProviderConfig,
    req: &AckWindowRequest,
    scopes: &HashSet<SyncScope, S>,
    filter: &SyncFilter,
    payload_tier: PayloadTier,
    max_inline_bytes: usize,
) -> AckWindowResponse {
    let _ = sync::touch_lease_cursor(store.pool(), &req.lease_id, req.ack_through_seq).await;
    let (floor, head) = sync::log_bounds(store.pool())
        .await
        .unwrap_or((0, req.ack_through_seq));
    let mut nack_batches = Vec::new();
    let mut gap = None;
    let max_ranges = usize::try_from(config.policy.max_nack_ranges).unwrap_or(8);
    let max_events = i64::try_from(config.policy.max_batch_events).unwrap_or(100);

    for range in req.nack_ranges.iter().take(max_ranges) {
        if range.from_seq > range.to_seq {
            continue;
        }
        if range.from_seq <= floor {
            gap = Some(GapNotice {
                missed_from_seq: range.from_seq,
                missed_to_seq: range.to_seq,
                action: GapAction::Reconcile,
                log_floor_seq: floor,
                head_seq: head,
            });
            continue;
        }
        let Ok(events) = sync::fetch_events_range(
            store.pool(),
            scopes,
            filter,
            &config.domain,
            range.from_seq,
            range.to_seq,
            max_events,
        )
        .await
        else {
            continue;
        };
        if events.is_empty() {
            continue;
        }
        let shaped: Vec<DeltaEvent> = events
            .into_iter()
            .map(|ev| apply_payload_tier(ev, payload_tier, max_inline_bytes))
            .collect();
        let from_seq = shaped.first().map_or(range.from_seq, |e| e.seq);
        let to_seq = shaped.last().map_or(range.to_seq, |e| e.seq);
        nack_batches.push(DeltaBatch {
            lease_id: req.lease_id.clone(),
            from_seq,
            to_seq,
            prev_to_seq: from_seq.saturating_sub(1),
            coalesced: false,
            encoding: None,
            wire_bytes: None,
            events: shaped,
        });
    }

    AckWindowResponse {
        lease_id: req.lease_id.clone(),
        cursor_seq: req.ack_through_seq,
        nack_batches,
        gap,
    }
}

fn accept_relay_if_present(guard: &mut RelayGuard, event: &DeltaEvent) -> bool {
    match event.relay.as_ref() {
        Some(relay) => guard.accept_and_mark(relay, Utc::now()),
        None => true,
    }
}

/// Returns the gap recovery action for a missed range starting at `missed_from_seq`.
///
/// Compaction deletes `seq <= log_floor_seq`, so the exact floor is already gone and
/// must trigger Level 1 reconciliation rather than a delta pull.
#[must_use]
pub(crate) fn gap_action_for_missed(missed_from_seq: u64, log_floor_seq: u64) -> GapAction {
    if missed_from_seq <= log_floor_seq {
        GapAction::Reconcile
    } else {
        GapAction::PullDelta
    }
}

async fn load_owned_lease_row(
    store: &Store,
    lease_id: &str,
    peer_domain: &str,
) -> Result<LeaseRow, SyncErrorBody> {
    let row = sync::get_lease(store.pool(), lease_id)
        .await
        .map_err(|e| {
            SyncErrorBody::new(
                SyncErrorCode::SyncUnavailable,
                format!("storage error: {e}"),
            )
        })?
        .ok_or_else(|| SyncErrorBody::new(SyncErrorCode::LeaseNotFound, "lease not found"))?;
    if !row.peer_domain.eq_ignore_ascii_case(peer_domain) {
        return Err(SyncErrorBody::new(
            SyncErrorCode::LeaseNotFound,
            "lease not found",
        ));
    }
    if !row.is_active(Utc::now()) {
        return Err(SyncErrorBody::new(
            SyncErrorCode::LeaseExpired,
            "lease has expired or been revoked",
        ));
    }
    Ok(row)
}

/// Sends a server message as UTF-8 text (`identity`) or a tagged binary compressed frame.
pub async fn send_ws_frame(
    socket: &mut WebSocket,
    frame: &WsServerMessage,
    codec: CompressionCodec,
    min_compress_bytes: usize,
) -> Result<usize, &'static str> {
    let raw = serde_json::to_vec(frame).map_err(|_| "serialize failed")?;
    if codec == CompressionCodec::Identity || raw.len() < min_compress_bytes {
        let len = raw.len();
        let text = String::from_utf8(raw).map_err(|_| "invalid utf8")?;
        socket
            .send(Message::Text(text.into()))
            .await
            .map_err(|_| "send failed")?;
        return Ok(len);
    }
    let (_, encoded) =
        encode_ws_frame(&raw, codec, min_compress_bytes).map_err(|_| "encode failed")?;
    let len = encoded.len();
    socket
        .send(Message::Binary(encoded.into()))
        .await
        .map_err(|_| "send failed")?;
    Ok(len)
}

#[cfg(test)]
mod tests {
    use super::*;
    use nodus_server_sdk::sync::{EntityKind, FullSyncPolicy, SeqRange, SyncOp};
    use sqlx::PgPool;

    fn test_config() -> ProviderConfig {
        ProviderConfig {
            bind: "127.0.0.1:0".parse().expect("addr"),
            domain: "nodus.example".to_owned(),
            base_url: "https://nodus.example".to_owned(),
            full_sync_policy: FullSyncPolicy::Allowlist,
            full_sync_allowlist: HashSet::new(),
            interactions_coalesce_ms: 3000,
            event_retention_secs: 604_800,
            alt_svc: None,
            policy: nodus_server_sdk::sync::SyncPolicy::default(),
        }
    }

    async fn seed_events_and_compact_floor_one(pool: &PgPool) -> u64 {
        for i in 1..=3 {
            sync::record_event(
                pool,
                SyncScope::Statuses,
                SyncOp::Upsert,
                EntityKind::Status,
                &format!("https://nodus.example/statuses/{i}"),
                Some("https://nodus.example/users/local"),
                "nodus.example",
                serde_json::json!({"content": format!("status {i}")}),
            )
            .await
            .expect("record event");
        }
        sqlx::query("UPDATE sync_event SET occurred_at = now() - interval '1 hour' WHERE seq = 1")
            .execute(pool)
            .await
            .expect("age first event");
        let (deleted, _, floor) = sync::compact_expired(pool, 60).await.expect("compact");
        assert_eq!(deleted, 1);
        assert_eq!(floor, 1);
        floor
    }

    async fn create_test_lease(pool: &PgPool, lease_id: &str, filter: &SyncFilter) {
        sync::create_lease(
            pool,
            lease_id,
            "peer.example",
            &[SyncScope::Statuses],
            filter,
            0,
            false,
            PayloadTier::default(),
            16_384,
            None,
            None,
            0,
            Utc::now() + chrono::Duration::hours(1),
        )
        .await
        .expect("create lease");
    }

    #[test]
    fn gap_action_treats_exact_floor_as_reconcile() {
        assert_eq!(gap_action_for_missed(10, 10), GapAction::Reconcile);
        assert_eq!(gap_action_for_missed(11, 10), GapAction::PullDelta);
    }

    #[sqlx::test(migrations = "../../crates/store/migrations")]
    async fn nack_at_exact_floor_returns_reconcile_and_next_seq_retransmits(pool: PgPool) {
        let floor = seed_events_and_compact_floor_one(&pool).await;
        let store = Store::from_pool(pool.clone());
        let config = test_config();
        let filter = SyncFilter::instance_public_origin_only();
        create_test_lease(&pool, "nsp_ack_floor", &filter).await;
        let mut scopes = HashSet::new();
        scopes.insert(SyncScope::Statuses);

        let at_floor = AckWindowRequest {
            lease_id: "nsp_ack_floor".to_owned(),
            ack_through_seq: floor,
            nack_ranges: vec![SeqRange {
                from_seq: floor,
                to_seq: 3,
            }],
        };
        let resp = process_ack_window(
            &store,
            &config,
            &at_floor,
            &scopes,
            &filter,
            PayloadTier::default(),
            16_384,
        )
        .await;
        let gap = resp.gap.expect("exact-floor NACK must yield a gap");
        assert_eq!(gap.action, GapAction::Reconcile);
        assert_eq!(gap.missed_from_seq, floor);
        assert_eq!(gap.missed_to_seq, 3);
        assert_eq!(gap.log_floor_seq, floor);
        assert_eq!(gap.head_seq, 3);
        assert!(resp.nack_batches.is_empty());

        let after_floor = AckWindowRequest {
            lease_id: "nsp_ack_floor".to_owned(),
            ack_through_seq: floor,
            nack_ranges: vec![SeqRange {
                from_seq: floor + 1,
                to_seq: 3,
            }],
        };
        let resp = process_ack_window(
            &store,
            &config,
            &after_floor,
            &scopes,
            &filter,
            PayloadTier::default(),
            16_384,
        )
        .await;
        assert!(resp.gap.is_none());
        assert_eq!(resp.nack_batches.len(), 1);
        let seqs: Vec<u64> = resp.nack_batches[0]
            .events
            .iter()
            .map(|ev| ev.seq)
            .collect();
        assert_eq!(seqs, vec![2, 3]);
        assert_eq!(resp.nack_batches[0].from_seq, 2);
        assert_eq!(resp.nack_batches[0].to_seq, 3);
    }
}
