//! The outbox repair path that refreshes an already stored note's attachments.

use std::time::Duration;

use serde_json::json;
use sqlx::PgPool;

use nodus_server_store::accounts::{self, RemoteAccount};
use nodus_server_store::media;
use nodus_server_store::statuses;
use nodus_server_store::Store;

use super::super::Budget;
use super::ingest::{store_note, Fetches};
use crate::state::{AppState, InstanceConfig};

fn test_state(pool: PgPool) -> AppState {
    AppState::new(
        Store::from_pool(pool),
        InstanceConfig {
            domain: "social.test".to_owned(),
            base_url: "https://social.test".to_owned(),
            title: "Nodus test".to_owned(),
            description: "A test instance".to_owned(),
            contact_email: None,
            api_version: "4.3.0".to_owned(),
            version: "0.1.0".to_owned(),
            registrations_open: false,
        },
    )
}

async fn seed_remote_author(pool: &PgPool) -> accounts::AccountRow {
    accounts::upsert_remote(
        pool,
        &RemoteAccount {
            uri: "https://misskey.test/users/coffee",
            username: "coffee",
            domain: "misskey.test",
            display_name: "Coffee",
            note: "",
            avatar_url: None,
            header_url: None,
            inbox_url: Some("https://misskey.test/users/coffee/inbox"),
            shared_inbox_url: None,
            public_key_pem: None,
            locked: false,
            bot: false,
        },
    )
    .await
    .expect("seed remote author")
}

#[sqlx::test(migrations = "../store/migrations")]
async fn an_existing_outbox_note_refreshes_its_attachment_media_type(pool: PgPool) {
    let state = test_state(pool.clone());
    let author = seed_remote_author(&pool).await;
    let note_uri = format!(
        "https://misskey.test/notes/{}",
        nodus_server_core::Id::new()
    );
    let attachment_url = "https://misskey.test/files/abc.webp";

    let broken = json!({
        "id": note_uri,
        "type": "Note",
        "attributedTo": author.uri,
        "published": "2026-01-01T00:00:00Z",
        "content": "<p>a picture</p>",
        "attachment": [{
            "type": "Document",
            "url": attachment_url
        }]
    });
    crate::activitypub::ingest_note(&state, &author, &broken)
        .await
        .expect("store the old attachment row");
    let status = statuses::by_uri(&pool, &note_uri)
        .await
        .expect("look up status")
        .expect("stored status");
    let before = media::by_status(&pool, &status.id)
        .await
        .expect("read old attachments");
    assert_eq!(before.len(), 1);
    assert_eq!(before[0].content_type, "application/octet-stream");
    let media_id = before[0].id.clone();

    let corrected = json!({
        "id": note_uri,
        "type": "Note",
        "attributedTo": author.uri,
        "published": "2026-01-01T00:00:00Z",
        "content": "<p>a picture</p>",
        "sensitive": true,
        "attachment": [{
            "type": "Document",
            "mediaType": "image/webp",
            "url": attachment_url,
            "name": "the picture",
            "width": 1280,
            "height": 720,
            "blurhash": "LEHV6nWB2yk8pyo0adR*.7kCMdnj"
        }]
    });
    let budget = Budget::start(Duration::from_secs(1));
    let mut fetches = Fetches::default();
    let stored = store_note(&state, &author, &corrected, None, &budget, &mut fetches)
        .await
        .expect("refresh existing note");
    assert!(stored.is_none(), "an existing note is not counted as new");

    let after = media::by_status(&pool, &status.id)
        .await
        .expect("read refreshed attachments");
    assert_eq!(after.len(), 1);
    assert_eq!(after[0].id, media_id, "the media row keeps its id");
    assert_eq!(after[0].content_type, "image/webp");
    assert_eq!(after[0].description, "the picture");
    assert_eq!(after[0].width, Some(1280));
    assert_eq!(after[0].height, Some(720));
    assert_eq!(
        after[0].blurhash.as_deref(),
        Some("LEHV6nWB2yk8pyo0adR*.7kCMdnj")
    );
    assert!(after[0].sensitive);
    assert_eq!(after[0].remote_url.as_deref(), Some(attachment_url));
}
