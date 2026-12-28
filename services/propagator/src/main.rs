//! `nodus-propagator` standalone binary entrypoint.

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "nodus_propagator=info".into()),
        )
        .init();
    nodus_propagator::run().await
}
