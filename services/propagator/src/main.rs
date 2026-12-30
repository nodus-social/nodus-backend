//! `nodus-propagator` standalone binary entrypoint.

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    nodus_propagator::run().await
}
