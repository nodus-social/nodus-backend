//! `nodus-sync-provider` standalone binary entrypoint.

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    nodus_sync_provider::run().await
}
