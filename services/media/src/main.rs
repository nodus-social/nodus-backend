//! `nodus-media` — the bytes half of the media surface.
//!
//! The run path lives in `nodus_server_media::run` so `nodus media-worker` starts exactly
//! this process. This binary is the deployed unit's name and nothing else.

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    nodus_server_proto::spawn_docs_reporter(
        "nodus-media",
        nodus_server_media::serve::MEDIA_BUILD_VERSION,
        nodus_server_media::serve::MEDIA_BUILD_SHA,
        nodus_server_media::serve::openapi_json().to_owned(),
    );
    nodus_server_media::run().await
}
