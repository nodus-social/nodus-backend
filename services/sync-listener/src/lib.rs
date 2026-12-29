//! `nodus-sync-listener` — standalone Nodus Sync Protocol v1 (`nodus.sync.v1`) listener.

pub mod client;
pub mod config;
pub mod peer;
pub mod sse;

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use anyhow::anyhow;
use nodus_server_proto::control::control_server::Control;
use nodus_server_proto::control::{TriggerReply, TriggerRequest};
use nodus_server_runtime as runtime;
use nodus_server_store::sync;
use tokio::sync::Notify;
use tokio::task::JoinHandle;
use tonic::{Request, Response, Status};
use tracing::{info, warn};

pub use config::ListenerConfig;

struct Worker {
    reconcile_wake: Arc<Notify>,
    sync_wake: Arc<Notify>,
}

#[tonic::async_trait]
impl Control for Worker {
    async fn trigger(
        &self,
        request: Request<TriggerRequest>,
    ) -> Result<Response<TriggerReply>, Status> {
        let work = request.into_inner().work;
        let accepted = matches!(work.as_str(), "" | "sync" | "reconcile");
        if accepted {
            if work == "reconcile" {
                self.reconcile_wake.notify_waiters();
            } else {
                self.sync_wake.notify_one();
            }
        }
        Ok(Response::new(TriggerReply {
            accepted,
            detail: if accepted {
                format!("queued {work:?}")
            } else {
                format!("this service does not do {work:?}")
            },
        }))
    }
}

/// Describes what `nodus sync-listener` starts and where its control listener binds.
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
    ("sync-listener", "nodus_sync_listener::run", listen)
}

/// Runs the listener worker until shutdown.
pub async fn run() -> anyhow::Result<()> {
    let agent = runtime::init("sync-listener");
    let rt_config = runtime::read().map_err(|e| anyhow!("{e}"))?;
    let store = runtime::prepare(&rt_config)
        .await
        .map_err(|e| anyhow!("{e}"))?;
    if rt_config.migrate_only {
        info!("migrations applied");
        return Ok(());
    }

    let listener_cfg = Arc::new(ListenerConfig::from_env(
        &rt_config.instance.domain,
        &rt_config.instance.base_url,
    ));
    let client = client::SyncClient::new(
        listener_cfg.key_id.clone(),
        listener_cfg.private_key_pem.clone(),
    );

    // Seed any configured peers from NODUS_SYNC_PEERS into `sync_subscription`.
    for seed in &listener_cfg.seed_peers {
        let filter = ListenerConfig::default_filter_for_mode(seed.filter_mode);
        if let Err(error) = sync::upsert_subscription(
            store.pool(),
            &seed.domain,
            &seed.base_url,
            &filter,
            listener_cfg.suppress_ap_push,
        )
        .await
        {
            warn!(peer = %seed.domain, %error, "failed seeding sync_subscription");
        }
    }

    let reconcile_wake = Arc::new(Notify::new());
    let sync_wake = Arc::new(Notify::new());
    let telemetry = rt_config.telemetry.clone().map(|addr| {
        runtime::serve_worker(
            addr,
            Arc::clone(&agent),
            Worker {
                reconcile_wake: Arc::clone(&reconcile_wake),
                sync_wake: Arc::clone(&sync_wake),
            },
        )
    });

    let supervisor = tokio::spawn(supervise_peers(
        store,
        client,
        listener_cfg,
        reconcile_wake,
        sync_wake,
    ));
    info!("nodus-sync-listener running");
    runtime::shutdown().await;
    supervisor.abort();
    runtime::stop_telemetry(telemetry).await;
    Ok(())
}

async fn supervise_peers(
    store: nodus_server_store::Store,
    client: client::SyncClient,
    config: Arc<ListenerConfig>,
    reconcile_wake: Arc<Notify>,
    sync_wake: Arc<Notify>,
) {
    let mut tasks: HashMap<String, JoinHandle<()>> = HashMap::new();
    let mut tick = tokio::time::interval(Duration::from_secs(30));

    loop {
        match sync::list_active_subscriptions(store.pool()).await {
            Ok(rows) => {
                let active: std::collections::HashSet<String> =
                    rows.iter().map(|r| r.peer_domain.clone()).collect();
                tasks.retain(|domain, handle| {
                    if active.contains(domain) && !handle.is_finished() {
                        true
                    } else {
                        handle.abort();
                        false
                    }
                });
                for row in rows {
                    if tasks.contains_key(&row.peer_domain) {
                        continue;
                    }
                    let domain = row.peer_domain.clone();
                    info!(peer = %domain, "spawning sync-listener task");
                    let handle = tokio::spawn(peer::run_peer_loop(
                        store.clone(),
                        client.clone(),
                        Arc::clone(&config),
                        row,
                        Arc::clone(&reconcile_wake),
                    ));
                    tasks.insert(domain, handle);
                }
            }
            Err(error) => {
                warn!(%error, "failed listing sync_subscription rows");
            }
        }

        tokio::select! {
            _ = tick.tick() => {}
            () = sync_wake.notified() => {}
        }
    }
}
