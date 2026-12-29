//! `nodus-sync-listener` standalone binary entrypoint.

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    nodus_sync_listener::run().await
}
