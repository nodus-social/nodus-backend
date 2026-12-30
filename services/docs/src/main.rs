//! `nodus-docs` standalone binary entrypoint.

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    nodus_docs::run().await
}
