//! `nodus-propagator` — horizontally-scalable micro-batched update propagator.
//!
//! Receives domain events over internal gRPC (`nodus.events.EventPropagator`),
//! coalesces rapid duplicates per `(topic, kind, entity_id)` within a short
//! micro-batch window (`NODUS_PROPAGATOR_BATCH_MS`, default 150ms), and fans out
//! batched SSE frames to clients and remote servers subscribed to specific topics
//! (`status:<id>`, `account:<id>:followers`, `account:<id>:following`, `user:<id>`).

use std::collections::{BTreeMap, HashSet};
use std::convert::Infallible;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use axum::extract::{Query, State};
use axum::response::sse::{Event, KeepAlive, Sse};
use axum::routing::get;
use axum::Router;
use futures_util::Stream;
use nodus_server_proto::events::event_propagator_server::{EventPropagator, EventPropagatorServer};
use nodus_server_proto::events::{PublishAck, UpdateBatch, UpdateEvent};
use nodus_server_runtime as runtime;
use serde::{Deserialize, Serialize};
use tokio::sync::{broadcast, watch, Mutex};
use tokio_stream::wrappers::BroadcastStream;
use tokio_stream::StreamExt as _;
use tonic::{Request, Response, Status};
use tracing::info;

pub const DEFAULT_HTTP_BIND: &str = "0.0.0.0:3008";
pub const DEFAULT_GRPC_BIND: &str = "0.0.0.0:3009";

#[derive(Debug, Clone, Serialize)]
struct WireUpdate {
    topic: String,
    kind: String,
    entity_id: String,
    payload: serde_json::Value,
    ts_ms: i64,
}

#[derive(Debug, Clone, Serialize)]
struct WireBatch {
    topic: String,
    updates: Vec<WireUpdate>,
}

type PendingKey = (String, String, String);

#[derive(Clone)]
struct PropagatorState {
    pending: Arc<Mutex<BTreeMap<PendingKey, WireUpdate>>>,
    tx: broadcast::Sender<WireBatch>,
    max_batch: usize,
}

impl PropagatorState {
    fn new(max_batch: usize) -> Self {
        let (tx, _) = broadcast::channel(4096);
        Self {
            pending: Arc::new(Mutex::new(BTreeMap::new())),
            tx,
            max_batch,
        }
    }

    async fn enqueue(&self, ev: UpdateEvent) {
        let payload = serde_json::from_str(&ev.payload_json).unwrap_or(serde_json::Value::Null);
        let key = (ev.topic.clone(), ev.kind.clone(), ev.entity_id.clone());
        let update = WireUpdate {
            topic: ev.topic,
            kind: ev.kind,
            entity_id: ev.entity_id,
            payload,
            ts_ms: ev.ts_ms,
        };
        let mut guard = self.pending.lock().await;
        guard.insert(key, update);
        if guard.len() >= self.max_batch {
            let drained = std::mem::take(&mut *guard);
            drop(guard);
            self.flush_map(drained);
        }
    }

    async fn flush(&self) {
        let drained = {
            let mut guard = self.pending.lock().await;
            if guard.is_empty() {
                return;
            }
            std::mem::take(&mut *guard)
        };
        self.flush_map(drained);
    }

    fn flush_map(&self, drained: BTreeMap<PendingKey, WireUpdate>) {
        let mut by_topic: BTreeMap<String, Vec<WireUpdate>> = BTreeMap::new();
        for (_, update) in drained {
            by_topic
                .entry(update.topic.clone())
                .or_default()
                .push(update);
        }
        for (topic, updates) in by_topic {
            let _ = self.tx.send(WireBatch { topic, updates });
        }
    }
}

#[tonic::async_trait]
impl EventPropagator for PropagatorState {
    async fn publish(&self, request: Request<UpdateEvent>) -> Result<Response<PublishAck>, Status> {
        self.enqueue(request.into_inner()).await;
        Ok(Response::new(PublishAck { accepted: 1 }))
    }

    async fn publish_batch(
        &self,
        request: Request<UpdateBatch>,
    ) -> Result<Response<PublishAck>, Status> {
        let events = request.into_inner().events;
        let count = u32::try_from(events.len()).unwrap_or(u32::MAX);
        for ev in events {
            self.enqueue(ev).await;
        }
        Ok(Response::new(PublishAck { accepted: count }))
    }
}

#[derive(Debug, Default, Deserialize)]
struct TopicsQuery {
    /// Comma-separated list of topics, e.g. `status:123,account:456:followers`.
    topics: Option<String>,
}

async fn stream_topics(
    State(state): State<PropagatorState>,
    Query(query): Query<TopicsQuery>,
) -> Sse<impl Stream<Item = Result<Event, Infallible>>> {
    let wanted: HashSet<String> = query
        .topics
        .unwrap_or_default()
        .split(',')
        .map(|s| s.trim().to_owned())
        .filter(|s| !s.is_empty())
        .collect();

    let rx = state.tx.subscribe();
    let stream = BroadcastStream::new(rx).filter_map(move |msg| {
        let batch = msg.ok()?;
        if !wanted.is_empty() && !wanted.contains(&batch.topic) {
            return None;
        }
        let data = serde_json::to_string(&batch).ok()?;
        Some(Ok(Event::default().event("batch").data(data)))
    });

    Sse::new(stream).keep_alive(KeepAlive::new().interval(Duration::from_secs(20)))
}

/// Describes what this role would start and where it would listen (for `--dry-run`).
pub fn plan() -> (&'static str, &'static str, String) {
    plan_on("NODUS_BIND", DEFAULT_HTTP_BIND)
}

/// Same as [`plan`], reading the HTTP bind address from `var` (used by `nodus aio`).
pub fn plan_on(var: &str, default_http: &str) -> (&'static str, &'static str, String) {
    let http = std::env::var(var).unwrap_or_else(|_| default_http.to_owned());
    let grpc = std::env::var("NODUS_PROPAGATOR_GRPC_BIND")
        .unwrap_or_else(|_| DEFAULT_GRPC_BIND.to_owned());
    (
        "propagator",
        "nodus_propagator::run",
        format!("{http} (gRPC {grpc})"),
    )
}

/// Runs `nodus-propagator` standalone, reading bind addresses from the environment.
pub async fn run() -> anyhow::Result<()> {
    let agent = runtime::init_with_default_filter("propagator", "nodus_propagator=info");
    let http_bind: SocketAddr = std::env::var("NODUS_BIND")
        .unwrap_or_else(|_| DEFAULT_HTTP_BIND.to_owned())
        .parse()?;
    let grpc_bind: SocketAddr = std::env::var("NODUS_PROPAGATOR_GRPC_BIND")
        .unwrap_or_else(|_| DEFAULT_GRPC_BIND.to_owned())
        .parse()?;
    let telemetry = runtime::read_telemetry()
        .map_err(|error| anyhow::anyhow!("{error}"))?
        .map(|address| runtime::serve_telemetry(address, agent));
    let (stop_tx, stop_rx) = watch::channel(false);
    let shutdown = tokio::spawn(async move {
        runtime::shutdown().await;
        let _ = stop_tx.send(true);
    });
    let result = run_until(http_bind, grpc_bind, stop_rx).await;
    shutdown.abort();
    runtime::stop_telemetry(telemetry).await;
    result
}

/// Runs `nodus-propagator` on explicit HTTP and gRPC addresses until `stop` becomes `true`.
pub async fn run_until(
    http_bind: SocketAddr,
    grpc_bind: SocketAddr,
    stop: watch::Receiver<bool>,
) -> anyhow::Result<()> {
    let batch_ms: u64 = std::env::var("NODUS_PROPAGATOR_BATCH_MS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(150)
        .clamp(25, 5000);
    let max_batch: usize = std::env::var("NODUS_PROPAGATOR_MAX_BATCH")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(100)
        .clamp(1, 5000);

    let state = PropagatorState::new(max_batch);

    // Background micro-batch flush loop.
    {
        let flusher = state.clone();
        let mut flush_stop = stop.clone();
        tokio::spawn(async move {
            let mut interval = tokio::time::interval(Duration::from_millis(batch_ms));
            loop {
                tokio::select! {
                    _ = interval.tick() => flusher.flush().await,
                    () = wait_stop(&mut flush_stop) => {
                        flusher.flush().await;
                        return;
                    }
                }
            }
        });
    }

    info!(%http_bind, %grpc_bind, batch_ms, max_batch, "starting nodus-propagator");

    let app = Router::new()
        .route("/healthz", get(|| async { "ok" }))
        .route("/api/v1/stream/topics", get(stream_topics))
        .with_state(state.clone());

    let listener = tokio::net::TcpListener::bind(http_bind).await?;
    let mut http_stop = stop.clone();
    let mut grpc_stop = stop;

    let http_server = axum::serve(listener, app).with_graceful_shutdown(async move {
        wait_stop(&mut http_stop).await;
    });
    let grpc_server = tonic::transport::Server::builder()
        .add_service(EventPropagatorServer::new(state))
        .serve_with_shutdown(grpc_bind, async move {
            wait_stop(&mut grpc_stop).await;
        });

    tokio::try_join!(
        async { http_server.await.map_err(anyhow::Error::from) },
        async { grpc_server.await.map_err(anyhow::Error::from) },
    )?;
    Ok(())
}

async fn wait_stop(stop: &mut watch::Receiver<bool>) {
    loop {
        if *stop.borrow_and_update() {
            return;
        }
        if stop.changed().await.is_err() {
            return;
        }
    }
}
