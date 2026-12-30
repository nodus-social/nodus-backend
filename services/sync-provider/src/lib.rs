//! `nodus-sync-provider` — standalone Nodus Sync Protocol v1 (`nodus.sync.v1`) provider.

pub mod auth;
pub mod config;
pub mod hub;
pub mod routes;
pub mod session;

use std::net::SocketAddr;
use std::sync::Arc;

use anyhow::anyhow;
use nodus_server_runtime as runtime;
use tokio::sync::watch;
use tracing::info;

pub use config::{ProviderConfig, DEFAULT_HTTP_BIND};

/// Describes what `nodus sync-provider` starts and where it listens, without binding.
#[must_use]
pub fn plan() -> (&'static str, &'static str, String) {
    plan_on("NODUS_SYNC_PROVIDER_BIND", DEFAULT_HTTP_BIND)
}

/// Variant of [`plan`] reading an explicit env var name (used by `nodus aio --dry-run`).
#[must_use]
pub fn plan_on(env_var: &str, default_bind: &str) -> (&'static str, &'static str, String) {
    let bind = std::env::var(env_var)
        .or_else(|_| std::env::var("NODUS_BIND"))
        .unwrap_or_else(|_| default_bind.to_owned());
    ("sync-provider", "nodus_sync_provider::run", bind)
}

/// Starts the provider as a standalone process with its own logging, store, and shutdown.
pub async fn run() -> anyhow::Result<()> {
    let agent = runtime::init("sync-provider");
    let rt_config = runtime::read().map_err(|e| anyhow!("{e}"))?;
    let store = runtime::prepare(&rt_config)
        .await
        .map_err(|e| anyhow!("{e}"))?;
    if rt_config.migrate_only {
        info!("migrations applied");
        return Ok(());
    }
    let telemetry = rt_config
        .telemetry
        .clone()
        .map(|addr| runtime::serve_telemetry(addr, agent));
    let provider_cfg =
        ProviderConfig::from_env(&rt_config.instance.domain, &rt_config.instance.base_url)?;
    let (stop_tx, stop_rx) = watch::channel(false);
    let bind = provider_cfg.bind;
    let serve_task = tokio::spawn(run_with_store(store, provider_cfg, stop_rx));
    runtime::shutdown().await;
    let _ = stop_tx.send(true);
    let res = serve_task.await.map_err(|e| anyhow!("join error: {e}"))?;
    runtime::stop_telemetry(telemetry).await;
    info!(%bind, "sync-provider stopped");
    res
}

/// Starts the provider listening on `bind` until `stop` flips to `true`.
pub async fn run_until(bind: SocketAddr, stop: watch::Receiver<bool>) -> anyhow::Result<()> {
    let rt_config = runtime::read().map_err(|e| anyhow!("{e}"))?;
    let store = runtime::prepare(&rt_config)
        .await
        .map_err(|e| anyhow!("{e}"))?;
    let mut cfg =
        ProviderConfig::from_env(&rt_config.instance.domain, &rt_config.instance.base_url)?;
    cfg.bind = bind;
    run_with_store(store, cfg, stop).await
}

async fn run_with_store(
    store: nodus_server_store::Store,
    config: ProviderConfig,
    mut stop: watch::Receiver<bool>,
) -> anyhow::Result<()> {
    let hub = hub::SyncHub::new(config.domain.clone());
    let pump_task = tokio::spawn(hub::run_pg_event_pump(store.pool().clone(), hub.clone()));
    let flush_task = tokio::spawn(hub::run_interactions_flusher(
        hub.clone(),
        config.interactions_coalesce_ms,
    ));

    let state = routes::ProviderState {
        auth: auth::PeerAuth::new(store.clone()),
        store,
        config: Arc::new(config.clone()),
        hub,
    };
    let app = routes::router(state);
    let listener = tokio::net::TcpListener::bind(config.bind).await?;
    info!(bind = %config.bind, domain = %config.domain, "nodus-sync-provider listening");

    axum::serve(listener, app)
        .with_graceful_shutdown(async move {
            loop {
                if *stop.borrow_and_update() {
                    return;
                }
                if stop.changed().await.is_err() {
                    return;
                }
            }
        })
        .await?;

    pump_task.abort();
    flush_task.abort();
    Ok(())
}
