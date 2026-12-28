//! The instance's public face: the Mastodon-compatible API, the `ActivityPub` documents
//! and the auth pages.
//!
//! The run path lives in `nodus_server_api::run` so `nodus api` starts exactly this
//! process. This binary is the deployed unit's name and nothing else.

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let domain = std::env::var("NODUS_DOMAIN").unwrap_or_else(|_| "localhost".to_owned());
    nodus_server_proto::spawn_docs_reporter(
        "nodus-api",
        nodus_server_api::openapi::BUILD_VERSION,
        nodus_server_api::openapi::BUILD_SHA,
        nodus_server_api::openapi::spec_json(&domain),
    );
    nodus_server_api::run().await
}
