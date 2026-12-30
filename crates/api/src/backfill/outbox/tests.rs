//! The outbox repair path that refreshes an already stored note in place.

use std::time::Duration;

use serde_json::{json, Value};
use sqlx::PgPool;

use nodus_server_store::accounts::{self, AccountRow, RemoteAccount};
use nodus_server_store::media;
use nodus_server_store::quotes;
use nodus_server_store::statuses;
use nodus_server_store::Store;

use super::super::Budget;
use super::ingest::{store_note, Fetches};
use crate::state::{AppState, InstanceConfig};

pub(super) fn test_state(pool: PgPool) -> AppState {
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

pub(super) async fn seed_remote_account(pool: &PgPool, uri: &str, username: &str) -> AccountRow {
    let inbox_url = format!("{uri}/inbox");
    accounts::upsert_remote(
        pool,
        &RemoteAccount {
            uri,
            username,
            domain: "misskey.test",
            display_name: username,
            note: "",
            avatar_url: None,
            header_url: None,
            inbox_url: Some(inbox_url.as_str()),
            shared_inbox_url: None,
            public_key_pem: None,
            locked: false,
            bot: false,
        },
    )
    .await
    .expect("seed remote author")
}

pub(super) async fn seed_remote_author(pool: &PgPool) -> AccountRow {
    seed_remote_account(pool, "https://misskey.test/users/coffee", "coffee").await
}

pub(super) async fn revisit_outbox_note(
    state: &AppState,
    author: &AccountRow,
    note: &Value,
) -> Option<statuses::StatusRow> {
    let budget = Budget::start(Duration::from_secs(1));
    let mut fetches = Fetches::default();
    store_note(state, author, note, None, &budget, &mut fetches)
        .await
        .expect("revisit outbox note")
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

#[sqlx::test(migrations = "../store/migrations")]
async fn revisiting_an_unchanged_outbox_note_records_no_spurious_edit(pool: PgPool) {
    let state = test_state(pool.clone());
    let author = seed_remote_author(&pool).await;
    let note_uri = format!(
        "https://misskey.test/notes/{}",
        nodus_server_core::Id::new()
    );
    let note = json!({
        "id": note_uri,
        "type": "Note",
        "attributedTo": author.uri,
        "published": "2026-01-02T00:00:00Z",
        "content": "<p>unchanged :blobcat:</p>",
        "attachment": [{
            "type": "Document",
            "mediaType": "image/webp",
            "url": "https://misskey.test/files/unchanged.webp",
            "name": "a picture"
        }],
        "tag": [{
            "type": "Emoji",
            "name": ":blobcat:",
            "icon": { "type": "Image", "url": "https://misskey.test/emoji/blobcat.png" }
        }],
        "replies": { "totalItems": 1 }
    });
    crate::activitypub::ingest_note(&state, &author, &note)
        .await
        .expect("store a clean note");
    let before = statuses::by_uri(&pool, &note_uri)
        .await
        .expect("look up stored status")
        .expect("stored status");
    assert!(before.edited_at.is_none());

    assert!(revisit_outbox_note(&state, &author, &note).await.is_none());
    let after = statuses::by_uri(&pool, &note_uri)
        .await
        .expect("look up refreshed status")
        .expect("refreshed status");
    assert_eq!(after.id, before.id);
    assert_eq!(after.created_at, before.created_at);
    assert_eq!(after.content, before.content);
    assert_eq!(after.content_html, before.content_html);
    assert_eq!(after.edited_at, None, "an unchanged revisit is not an edit");
    assert!(
        statuses::edits(&pool, &after.id)
            .await
            .expect("read edits")
            .is_empty(),
        "an unchanged revisit records no edit history"
    );
    assert_eq!(after.remote_replies_count, Some(1));
}

#[sqlx::test(migrations = "../store/migrations")]
async fn revisiting_an_outbox_note_without_a_quote_drops_the_stale_relation(pool: PgPool) {
    let state = test_state(pool.clone());
    let author = seed_remote_author(&pool).await;
    let target_uri = "https://misskey.test/notes/stale-quote-target";
    let target_document = json!({
        "id": target_uri,
        "type": "Note",
        "attributedTo": author.uri,
        "published": "2025-12-31T00:00:00Z",
        "content": "<p>quoted</p>"
    });
    crate::activitypub::ingest_note(&state, &author, &target_document)
        .await
        .expect("store quoted target");
    let target = statuses::by_uri(&pool, target_uri)
        .await
        .expect("look up quoted target")
        .expect("quoted target");

    let note_uri = format!(
        "https://misskey.test/notes/{}",
        nodus_server_core::Id::new()
    );
    let quoted = json!({
        "id": note_uri,
        "type": "Note",
        "attributedTo": author.uri,
        "published": "2026-01-03T00:00:00Z",
        "content": "<p>plain</p>",
        "quoteUrl": target_uri
    });
    crate::activitypub::ingest_note(&state, &author, &quoted)
        .await
        .expect("store quoted note");
    let source = statuses::by_uri(&pool, &note_uri)
        .await
        .expect("look up quoted note")
        .expect("quoted note");
    let link = quotes::link(&pool, &source.id)
        .await
        .expect("read quote link")
        .expect("quote relation");
    assert_eq!(link.target_id.as_deref(), Some(target.id.as_str()));

    let plain = json!({
        "id": note_uri,
        "type": "Note",
        "attributedTo": author.uri,
        "published": "2026-01-03T00:00:00Z",
        "content": "<p>plain</p>"
    });
    assert!(revisit_outbox_note(&state, &author, &plain).await.is_none());
    assert!(
        quotes::link(&pool, &source.id)
            .await
            .expect("read quote link")
            .is_none(),
        "a removed quote field clears the stored relation"
    );
    let after = statuses::by_uri(&pool, &note_uri)
        .await
        .expect("look up refreshed note")
        .expect("refreshed note");
    assert_eq!(after.edited_at, None, "only the quote field changed");
}

#[sqlx::test(migrations = "../store/migrations")]
async fn backfilled_attachments_defer_media_bytes_until_viewed(pool: PgPool) {
    let state = test_state(pool.clone());
    let author = seed_remote_author(&pool).await;
    let note_uri = format!(
        "https://misskey.test/notes/{}",
        nodus_server_core::Id::new()
    );
    let attachment_url = "https://misskey.test/files/deferred.png";
    let note = json!({
        "id": note_uri,
        "type": "Note",
        "attributedTo": author.uri,
        "published": "2026-01-05T00:00:00Z",
        "content": "<p>a deferred picture</p>",
        "attachment": [{
            "type": "Document",
            "mediaType": "image/png",
            "url": attachment_url,
            "name": "deferred"
        }]
    });
    let budget = Budget::start(Duration::from_secs(1));
    let mut fetches = Fetches::default();
    let stored = store_note(&state, &author, &note, None, &budget, &mut fetches)
        .await
        .expect("store backfilled note")
        .expect("new status");
    let rows = media::by_status(&pool, &stored.id)
        .await
        .expect("read attachment metadata");
    assert_eq!(rows.len(), 1, "attachment metadata row is kept");
    assert!(rows[0].remote);
    assert_eq!(rows[0].remote_url.as_deref(), Some(attachment_url));

    let claimed = media::claim_pending_remote_previews(&pool, 100)
        .await
        .expect("claim sweep previews");
    assert!(
        claimed
            .iter()
            .all(|row| row.status_id.as_deref() != Some(&stored.id)),
        "historical backfill must not fetch media bytes in the background sweep"
    );
    let on_demand = media::claim_status_previews(&pool, &stored.id)
        .await
        .expect("claim on-demand previews");
    assert_eq!(on_demand.len(), 1, "viewing the status releases its media");
    let after = media::claim_status_previews(&pool, &stored.id)
        .await
        .expect("claim again");
    assert!(
        after.is_empty(),
        "an already-claimed view does not loop media fetches"
    );
}
