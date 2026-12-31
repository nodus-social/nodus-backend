//! The process around the pruning passes: configuration, storage, the control listener and
//! the stop signal.
//!
//! It lives here rather than in `services/prune/src/main.rs` so `nodus prune` starts
//! exactly this process. `services/prune` is a two-line wrapper and `nodus prune` calls the
//! same function, which is what keeps the deployed unit and the new entrypoint from
//! drifting.

use std::error::Error;
use std::sync::Arc;
use std::time::Duration;

use nodus_server_proto::control::control_server::Control;
use nodus_server_proto::control::{TriggerReply, TriggerRequest};
use nodus_server_runtime as runtime;
use nodus_server_store::Store;
use tonic::{Request, Response, Status};

/// An hour: media has a 24-hour grace, so anything faster is a scan for nothing.
const TICK: Duration = Duration::from_secs(3600);
/// Default retention for unreferenced cached remote statuses untouched locally (`0` disables).
const DEFAULT_REMOTE_STATUS_RETENTION_DAYS: i64 = 14;
/// Maximum unreferenced remote statuses pruned per hourly sweep.
const REMOTE_STATUS_PRUNE_BATCH: i64 = 500;
/// Default retention for NSP v1 `sync_event` rows (7 days).
const DEFAULT_SYNC_EVENT_RETENTION_SECS: i64 = 604_800;

fn sync_event_retention_secs() -> i64 {
    std::env::var("NODUS_SYNC_EVENT_RETENTION_SECS")
        .ok()
        .and_then(|v| v.trim().parse::<i64>().ok())
        .filter(|v| *v >= 3_600)
        .unwrap_or(DEFAULT_SYNC_EVENT_RETENTION_SECS)
}

fn remote_status_retention_days() -> i64 {
    std::env::var("NODUS_REMOTE_STATUS_RETENTION_DAYS")
        .ok()
        .and_then(|v| v.trim().parse::<i64>().ok())
        .filter(|v| *v >= 0)
        .unwrap_or(DEFAULT_REMOTE_STATUS_RETENTION_DAYS)
}

struct Worker {
    wake: Arc<tokio::sync::Notify>,
}

#[tonic::async_trait]
impl Control for Worker {
    async fn trigger(
        &self,
        request: Request<TriggerRequest>,
    ) -> Result<Response<TriggerReply>, Status> {
        let work = request.into_inner().work;
        let accepted = work.is_empty() || work == "prune";
        if accepted {
            self.wake.notify_one();
        }
        Ok(Response::new(TriggerReply {
            accepted,
            detail: if accepted {
                "a pruning pass is queued".to_owned()
            } else {
                format!("this service does not do {work:?}")
            },
        }))
    }
}

/// Run the pruning worker as its own process, with its own logging, telemetry and stop
/// signal.
///
/// # Errors
///
/// Fails when the configuration is wrong, the database cannot be prepared, or the control
/// listener cannot bind.
pub async fn run() -> anyhow::Result<()> {
    serve().await.map_err(|error| anyhow::anyhow!("{error}"))
}

/// What `nodus prune` starts and where it listens, without binding.
///
/// The address is read from the environment this run path reads, so `--dry-run` prints the
/// worker's own answer rather than a copy of it kept in the entrypoint.
#[must_use]
pub fn plan() -> (&'static str, &'static str, String) {
    let listen = match (
        std::env::var("NODUS_TELEMETRY_SOCKET"),
        std::env::var("NODUS_TELEMETRY_BIND"),
    ) {
        (Ok(socket), _) => format!("the control socket {socket}"),
        (_, Ok(address)) => format!("the control address {address}"),
        _ => "nothing (no NODUS_TELEMETRY_SOCKET or NODUS_TELEMETRY_BIND)".to_owned(),
    };
    ("prune", "nodus_server_prune::run", listen)
}

async fn serve() -> Result<(), Box<dyn Error>> {
    let agent = runtime::init("prune");
    let config = runtime::read()?;
    let store = runtime::prepare(&config).await?;
    if config.migrate_only {
        tracing::info!("migrations applied");
        return Ok(());
    }

    let wake = Arc::new(tokio::sync::Notify::new());
    let telemetry = config.telemetry.clone().map(|address| {
        let worker = Worker {
            wake: Arc::clone(&wake),
        };
        runtime::serve_worker(address, Arc::clone(&agent), worker)
    });

    let task = tokio::spawn(sweep(store, wake));
    tracing::info!("prune worker running");
    runtime::shutdown().await;
    task.abort();
    runtime::stop_telemetry(telemetry).await;
    Ok(())
}

async fn sweep(store: Store, wake: Arc<tokio::sync::Notify>) {
    let mut ticker = tokio::time::interval(TICK);
    loop {
        tokio::select! {
            _ = ticker.tick() => {}
            () = wake.notified() => {}
        }
        // Drop expired holders first so a single hourly sweep cascades dangling
        // `media_reference` rows and frees unreferenced `media_attachment` rows,
        // `federated_media_source` entries (`ON DELETE CASCADE`), and disk blobs.
        // Account tombstones share this clock: the grace window is checked hourly, and the
        // erasure is idempotent, so a wake-up between ticks costs one empty query.
        match nodus_server_store::accounts::purge_due(store.pool(), 100).await {
            Ok(0) => {}
            Ok(count) => tracing::info!(accounts = count, "erased account tombstones"),
            Err(error) => tracing::warn!(%error, "could not purge account tombstones"),
        }
        // Link-preview rows: the URL cache has a 7-day relevance window, and a preview
        // row for a soft-deleted status is dead weight the status FK never cascades.
        match nodus_server_store::link_previews::prune(store.pool()).await {
            Ok((0, 0)) => {}
            Ok((status_rows, url_rows)) => tracing::info!(
                status_previews = status_rows,
                cached_urls = url_rows,
                "pruned stale link previews"
            ),
            Err(error) => tracing::warn!(%error, "could not prune stale link previews"),
        }
        // Unreferenced cached remote statuses (e.g. unfollowed profiles and remote live
        // timeline posts) expire after `NODUS_REMOTE_STATUS_RETENTION_DAYS` (default 14)
        // days without a local touch, not after the post's original publication age.
        let retention_days = remote_status_retention_days();
        if retention_days > 0 {
            match nodus_server_store::statuses::prune_unreferenced_remote(
                store.pool(),
                retention_days,
                REMOTE_STATUS_PRUNE_BATCH,
            )
            .await
            {
                Ok(0) => {}
                Ok(count) => tracing::info!(
                    statuses = count,
                    untouched_days = retention_days,
                    "pruned unreferenced cached remote statuses"
                ),
                Err(error) => {
                    tracing::warn!(%error, "could not prune unreferenced remote statuses");
                }
            }
        }
        runtime::prune_media(&store).await;
        // NSP v1 event log compaction: retain 7 days by default and atomically advance
        // `sync_meta.log_floor_seq` so `410 cursor_expired` stays exact.
        let sync_retention = sync_event_retention_secs();
        match nodus_server_store::sync::compact_expired(store.pool(), sync_retention).await {
            Ok((0, 0, _)) => {}
            Ok((events, leases, log_floor_seq)) => tracing::info!(
                events,
                leases,
                log_floor_seq,
                "compacted expired NSP sync events and leases"
            ),
            Err(error) => tracing::warn!(%error, "could not compact expired NSP sync events"),
        }
    }
}
