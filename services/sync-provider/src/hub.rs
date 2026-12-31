//! Topic-indexed serialize-once multiplexer and global `interactions` coalescer.
//!
//! Every non-interaction `sync_event` is serialized ONCE into an `Arc<str>` and fanned
//! out immediately to every matching peer stream using `try_send` so a stalled peer
//! receives a `Gap` notice instead of blocking healthy subscribers.
//!
//! High-churn `interactions` updates are globally coalesced per `entity_uri` inside
//! `interactions_coalesce_ms` (default 3000ms), then serialized once and fanned out
//! identically to all interested subscribers.

use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex as StdMutex};
use std::time::Duration;

use nodus_server_sdk::sync::{DeltaEvent, FilterMode, SyncFilter, SyncScope};
use nodus_server_store::sync::{self, SYNC_NOTIFY_CHANNEL};
use sqlx::postgres::PgListener;
use sqlx::PgPool;
use tokio::sync::{mpsc, Mutex, RwLock};
use tracing::{debug, warn};

const SUBSCRIBER_CHANNEL_CAPACITY: usize = 256;

/// Unique identifier for one active stream connection on the hub.
pub type SubId = u64;

/// Message delivered from [`SyncHub`] to a peer's SSE or WebSocket stream task.
#[derive(Debug, Clone)]
pub enum HubMsg {
    /// Pre-serialized `DeltaEvent` JSON shared across all matching subscribers.
    Event { seq: u64, raw_json: Arc<str> },
    /// Emitted when the subscriber's bounded queue overflowed and events were dropped.
    Gap {
        missed_from_seq: u64,
        missed_to_seq: u64,
    },
}

struct SubscriberEntry {
    peer_domain: String,
    scopes: HashSet<SyncScope>,
    filter: SyncFilter,
    tx: mpsc::Sender<HubMsg>,
    gap_state: Arc<StdMutex<GapState>>,
}

#[derive(Debug, Default)]
struct GapState {
    pending: Option<(u64, u64)>,
    flusher_running: bool,
}

fn mark_dropped_locked(state: &mut GapState, seq: u64) -> bool {
    state.pending = Some(match state.pending {
        Some((from, to)) => (from.min(seq), to.max(seq)),
        None => (seq, seq),
    });
    if state.flusher_running {
        false
    } else {
        state.flusher_running = true;
        true
    }
}

fn spawn_gap_flusher(tx: &mpsc::Sender<HubMsg>, state: &Arc<StdMutex<GapState>>) {
    let tx = tx.clone();
    let state = Arc::clone(state);
    tokio::spawn(async move { flush_pending_gap(tx, state).await });
}

/// Waits for receiver capacity and delivers the pending overflow gap notice without
/// requiring another event publication to trigger it.
async fn flush_pending_gap(tx: mpsc::Sender<HubMsg>, state: Arc<StdMutex<GapState>>) {
    loop {
        {
            let mut guard = state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if guard.pending.is_none() {
                guard.flusher_running = false;
                return;
            }
        }
        let Ok(permit) = tx.reserve().await else {
            let mut guard = state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            guard.pending = None;
            guard.flusher_running = false;
            return;
        };
        let mut guard = state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let Some((missed_from_seq, missed_to_seq)) = guard.pending.take() else {
            drop(guard);
            drop(permit);
            continue;
        };
        permit.send(HubMsg::Gap {
            missed_from_seq,
            missed_to_seq,
        });
    }
}

struct HubInner {
    by_id: HashMap<SubId, SubscriberEntry>,
    by_actor: HashMap<String, HashSet<SubId>>,
    by_entity: HashMap<String, HashSet<SubId>>,
    instance_public: HashSet<SubId>,
    by_peer_count: HashMap<String, usize>,
}

impl HubInner {
    fn new() -> Self {
        Self {
            by_id: HashMap::new(),
            by_actor: HashMap::new(),
            by_entity: HashMap::new(),
            instance_public: HashSet::new(),
            by_peer_count: HashMap::new(),
        }
    }

    fn index_subscriber(&mut self, id: SubId, filter: &SyncFilter) {
        match filter.mode {
            FilterMode::InstancePublic => {
                self.instance_public.insert(id);
            }
            FilterMode::Watch => {
                for actor in &filter.actors {
                    self.by_actor.entry(actor.clone()).or_default().insert(id);
                }
                for entity in &filter.entities {
                    self.by_entity.entry(entity.clone()).or_default().insert(id);
                }
            }
        }
    }

    fn unindex_subscriber(&mut self, id: SubId, filter: &SyncFilter) {
        self.instance_public.remove(&id);
        for actor in &filter.actors {
            if let Some(set) = self.by_actor.get_mut(actor) {
                set.remove(&id);
                if set.is_empty() {
                    self.by_actor.remove(actor);
                }
            }
        }
        for entity in &filter.entities {
            if let Some(set) = self.by_entity.get_mut(entity) {
                set.remove(&id);
                if set.is_empty() {
                    self.by_entity.remove(entity);
                }
            }
        }
    }
}

/// Shared live fan-out hub for the provider service.
#[derive(Clone)]
pub struct SyncHub {
    publisher_host: String,
    next_id: Arc<AtomicU64>,
    inner: Arc<RwLock<HubInner>>,
    dirty_interactions: Arc<Mutex<HashMap<String, DeltaEvent>>>,
}

impl SyncHub {
    /// Creates an empty hub for `publisher_host`.
    pub fn new(publisher_host: impl Into<String>) -> Self {
        Self {
            publisher_host: publisher_host.into(),
            next_id: Arc::new(AtomicU64::new(1)),
            inner: Arc::new(RwLock::new(HubInner::new())),
            dirty_interactions: Arc::new(Mutex::new(HashMap::new())),
        }
    }

    /// Registers a subscriber if `peer_domain` is under `max_streams_per_peer`.
    pub async fn register(
        &self,
        peer_domain: String,
        scopes: HashSet<SyncScope>,
        filter: SyncFilter,
        max_streams_per_peer: usize,
    ) -> Option<(SubId, mpsc::Receiver<HubMsg>)> {
        let mut inner = self.inner.write().await;
        let peer_key = peer_domain.to_ascii_lowercase();
        let active = inner.by_peer_count.get(&peer_key).copied().unwrap_or(0);
        if active >= max_streams_per_peer {
            return None;
        }
        let id = self.next_id.fetch_add(1, Ordering::Relaxed);
        let (tx, rx) = mpsc::channel(SUBSCRIBER_CHANNEL_CAPACITY);
        inner.index_subscriber(id, &filter);
        inner.by_id.insert(
            id,
            SubscriberEntry {
                peer_domain: peer_key.clone(),
                scopes,
                filter,
                tx,
                gap_state: Arc::new(StdMutex::new(GapState::default())),
            },
        );
        *inner.by_peer_count.entry(peer_key).or_insert(0) += 1;
        Some((id, rx))
    }

    /// Unregisters a subscriber when its stream closes.
    pub async fn unregister(&self, id: SubId) {
        let mut inner = self.inner.write().await;
        if let Some(entry) = inner.by_id.remove(&id) {
            inner.unindex_subscriber(id, &entry.filter);
            if let Some(count) = inner.by_peer_count.get_mut(&entry.peer_domain) {
                *count = count.saturating_sub(1);
                if *count == 0 {
                    inner.by_peer_count.remove(&entry.peer_domain);
                }
            }
        }
    }

    /// Updates a live subscriber's filter in place without tearing down the stream.
    pub async fn update_filter(&self, id: SubId, new_filter: SyncFilter) {
        let mut inner = self.inner.write().await;
        let old_filter = match inner.by_id.get_mut(&id) {
            Some(entry) => std::mem::replace(&mut entry.filter, new_filter.clone()),
            None => return,
        };
        inner.unindex_subscriber(id, &old_filter);
        inner.index_subscriber(id, &new_filter);
    }

    /// Accepts a committed event: coalesces `interactions`, fans out everything else now.
    pub async fn publish_event(&self, event: DeltaEvent) {
        if event.scope == SyncScope::Interactions {
            let mut dirty = self.dirty_interactions.lock().await;
            dirty.insert(event.entity_uri.clone(), event);
            return;
        }
        self.fanout_serialized(&event).await;
    }

    /// Flushes globally coalesced `interactions` updates, serializing each once.
    pub async fn flush_interactions(&self) {
        let drained: Vec<DeltaEvent> = {
            let mut dirty = self.dirty_interactions.lock().await;
            if dirty.is_empty() {
                return;
            }
            dirty.drain().map(|(_, ev)| ev).collect()
        };
        for event in drained {
            self.fanout_serialized(&event).await;
        }
    }

    /// Serializes `event` once into `Arc<str>` and delivers to all matching subscribers.
    pub async fn fanout_serialized(&self, event: &DeltaEvent) {
        let raw_json: Arc<str> = match serde_json::to_string(event) {
            Ok(json) => Arc::from(json),
            Err(error) => {
                warn!(seq = event.seq, %error, "failed to serialize sync event");
                return;
            }
        };

        let mut inner = self.inner.write().await;
        let mut candidates: HashSet<SubId> = inner.instance_public.iter().copied().collect();
        if let Some(actor) = event.actor_uri.as_deref() {
            if let Some(subs) = inner.by_actor.get(actor) {
                candidates.extend(subs.iter().copied());
            }
        }
        if let Some(subs) = inner.by_entity.get(&event.entity_uri) {
            candidates.extend(subs.iter().copied());
        }

        for sub_id in candidates {
            let Some(entry) = inner.by_id.get_mut(&sub_id) else {
                continue;
            };
            if !entry.scopes.contains(&event.scope) {
                continue;
            }
            if !entry.filter.matches_event(event, &self.publisher_host) {
                continue;
            }

            // Keep ordering: while a gap notice is pending, drop later events into that
            // range; the flusher delivers the notice as soon as the receiver drains.
            let mut start_flusher = false;
            {
                let mut gap = entry
                    .gap_state
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                if gap.pending.is_some() {
                    start_flusher = mark_dropped_locked(&mut gap, event.seq);
                } else {
                    let msg = HubMsg::Event {
                        seq: event.seq,
                        raw_json: Arc::clone(&raw_json),
                    };
                    if matches!(
                        entry.tx.try_send(msg),
                        Err(mpsc::error::TrySendError::Full(_))
                    ) {
                        start_flusher = mark_dropped_locked(&mut gap, event.seq);
                    }
                }
            }
            if start_flusher {
                spawn_gap_flusher(&entry.tx, &entry.gap_state);
            }
        }
    }

    /// Returns count of currently attached streams (for tests and metrics).
    #[cfg(test)]
    pub async fn subscriber_count(&self) -> usize {
        self.inner.read().await.by_id.len()
    }
}

/// Background loop flushing globally coalesced `interactions` updates on a fixed cadence.
pub async fn run_interactions_flusher(hub: SyncHub, coalesce_ms: u64) {
    let interval = Duration::from_millis(coalesce_ms.max(250));
    let mut ticker = tokio::time::interval(interval);
    loop {
        ticker.tick().await;
        hub.flush_interactions().await;
    }
}

/// Background loop consuming `pg_notify('nodus_sync_events')` with a 1s poll fallback.
pub async fn run_pg_event_pump(pool: PgPool, hub: SyncHub) {
    let (_, initial_head) = sync::log_bounds(&pool).await.unwrap_or((0, 0));
    let mut last_seen = initial_head;
    let mut listener = match PgListener::connect_with(&pool).await {
        Ok(mut l) => {
            if let Err(error) = l.listen(SYNC_NOTIFY_CHANNEL).await {
                warn!(%error, "could not LISTEN on {SYNC_NOTIFY_CHANNEL}; falling back to polling");
                None
            } else {
                Some(l)
            }
        }
        Err(error) => {
            warn!(%error, "could not open PgListener; falling back to polling");
            None
        }
    };

    let mut fallback_tick = tokio::time::interval(Duration::from_secs(1));
    loop {
        if let Some(ref mut l) = listener {
            tokio::select! {
                res = l.recv() => {
                    if let Err(error) = res {
                        warn!(%error, "PgListener error; continuing with fallback poll");
                        listener = None;
                    }
                }
                _ = fallback_tick.tick() => {}
            }
        } else {
            fallback_tick.tick().await;
        }

        loop {
            match sync::events_after(&pool, last_seen, None, 200).await {
                Ok(events) if events.is_empty() => break,
                Ok(events) => {
                    let count = events.len();
                    for event in events {
                        if event.seq > last_seen {
                            last_seen = event.seq;
                        }
                        hub.publish_event(event).await;
                    }
                    debug!(events = count, last_seen, "fanned out sync events");
                    if count < 200 {
                        break;
                    }
                }
                Err(error) => {
                    warn!(%error, "failed to poll sync_event");
                    break;
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::Utc;
    use nodus_server_sdk::sync::{EntityKind, SyncOp};
    use serde_json::json;

    fn sample_event(seq: u64, scope: SyncScope, actor: &str, uri: &str) -> DeltaEvent {
        DeltaEvent {
            seq,
            occurred_at: Utc::now(),
            scope,
            op: if scope == SyncScope::Interactions {
                SyncOp::Counters
            } else {
                SyncOp::Upsert
            },
            entity_kind: EntityKind::Status,
            entity_uri: uri.to_owned(),
            actor_uri: Some(actor.to_owned()),
            origin_host: "a.example".to_owned(),
            version: seq,
            payload: json!({"seq": seq}),
            payload_ref: None,
            relay: None,
            idempotency_key: None,
        }
    }

    #[tokio::test]
    async fn multiplexes_once_and_respects_topic_filters() {
        let hub = SyncHub::new("a.example");
        let mut scopes = HashSet::new();
        scopes.insert(SyncScope::Statuses);

        let mut watch_a = SyncFilter::default();
        watch_a
            .actors
            .insert("https://a.example/users/alice".to_owned());

        let mut watch_b = SyncFilter::default();
        watch_b
            .actors
            .insert("https://a.example/users/bob".to_owned());

        let (id1, mut rx1) = hub
            .register("peer1.test".to_owned(), scopes.clone(), watch_a, 2)
            .await
            .expect("sub1");
        let (id2, mut rx2) = hub
            .register(
                "peer2.test".to_owned(),
                scopes.clone(),
                SyncFilter::instance_public_origin_only(),
                2,
            )
            .await
            .expect("sub2");
        let (id3, mut rx3) = hub
            .register("peer3.test".to_owned(), scopes, watch_b, 2)
            .await
            .expect("sub3");

        let ev = sample_event(
            1,
            SyncScope::Statuses,
            "https://a.example/users/alice",
            "https://a.example/statuses/1",
        );
        hub.publish_event(ev).await;

        let m1 = rx1.try_recv().expect("peer1 should receive");
        let m2 = rx2.try_recv().expect("peer2 should receive");
        assert!(rx3.try_recv().is_err(), "peer3 should not receive");

        match (m1, m2) {
            (
                HubMsg::Event {
                    raw_json: r1,
                    seq: s1,
                },
                HubMsg::Event {
                    raw_json: r2,
                    seq: s2,
                },
            ) => {
                assert_eq!(s1, 1);
                assert_eq!(s2, 1);
                assert!(Arc::ptr_eq(&r1, &r2), "serialized once and shared via Arc");
            }
            _ => panic!("expected Event messages"),
        }

        hub.unregister(id1).await;
        hub.unregister(id2).await;
        hub.unregister(id3).await;
        assert_eq!(hub.subscriber_count().await, 0);
    }

    #[tokio::test]
    async fn globally_coalesces_interactions_per_entity() {
        let hub = SyncHub::new("a.example");
        let mut scopes = HashSet::new();
        scopes.insert(SyncScope::Interactions);
        let (id, mut rx) = hub
            .register(
                "peer.test".to_owned(),
                scopes,
                SyncFilter::instance_public_origin_only(),
                2,
            )
            .await
            .expect("sub");

        hub.publish_event(sample_event(
            10,
            SyncScope::Interactions,
            "https://a.example/users/alice",
            "https://a.example/statuses/99",
        ))
        .await;
        hub.publish_event(sample_event(
            11,
            SyncScope::Interactions,
            "https://a.example/users/alice",
            "https://a.example/statuses/99",
        ))
        .await;

        assert!(rx.try_recv().is_err(), "buffered until flush");
        hub.flush_interactions().await;

        match rx.try_recv().expect("flushed interaction") {
            HubMsg::Event { seq, .. } => assert_eq!(seq, 11),
            HubMsg::Gap { .. } => panic!("unexpected gap"),
        }
        assert!(rx.try_recv().is_err(), "only latest coalesced update sent");
        hub.unregister(id).await;
    }

    #[tokio::test]
    async fn overflow_gap_is_delivered_after_drain_without_new_publish() {
        let hub = SyncHub::new("a.example");
        let mut scopes = HashSet::new();
        scopes.insert(SyncScope::Statuses);
        let (id, mut rx) = hub
            .register(
                "peer.test".to_owned(),
                scopes,
                SyncFilter::instance_public_origin_only(),
                2,
            )
            .await
            .expect("sub");

        let overflow_seq = u64::try_from(SUBSCRIBER_CHANNEL_CAPACITY).unwrap_or(256) + 1;
        for seq in 1..=overflow_seq {
            hub.publish_event(sample_event(
                seq,
                SyncScope::Statuses,
                "https://a.example/users/alice",
                "https://a.example/statuses/overflow",
            ))
            .await;
        }

        let mut drained = 0usize;
        while drained < SUBSCRIBER_CHANNEL_CAPACITY {
            match rx.try_recv().expect("queued event") {
                HubMsg::Event { .. } => drained += 1,
                HubMsg::Gap { .. } => panic!("gap arrived before the receiver drained"),
            }
        }
        assert_eq!(drained, SUBSCRIBER_CHANNEL_CAPACITY);

        let msg = tokio::time::timeout(Duration::from_secs(1), rx.recv())
            .await
            .expect("gap delivered without another publish")
            .expect("channel alive");
        match msg {
            HubMsg::Gap {
                missed_from_seq,
                missed_to_seq,
            } => {
                assert_eq!(missed_from_seq, overflow_seq);
                assert_eq!(missed_to_seq, overflow_seq);
            }
            HubMsg::Event { seq, .. } => panic!("expected gap, got event {seq}"),
        }
        hub.unregister(id).await;
    }
}
