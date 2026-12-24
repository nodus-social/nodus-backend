//! Outbox revisits that rebuild a stored note from a richer peer document.

use std::time::Duration;

use serde_json::json;
use sqlx::PgPool;

use nodus_server_store::media;
use nodus_server_store::quotes;
use nodus_server_store::statuses;

use super::super::Budget;
use super::tests::{revisit_outbox_note, seed_remote_account, seed_remote_author, test_state};

#[sqlx::test(migrations = "../store/migrations")]
async fn an_existing_outbox_note_is_refreshed_in_place_when_the_outbox_is_revisited(pool: PgPool) {
    let state = test_state(pool.clone());
    let author = seed_remote_author(&pool).await;
    let target_uri = "https://misskey.test/notes/auc9cgdy8zgo25ts";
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
    let attachment_url = "https://misskey.test/files/abc.webp";
    let raw_content = format!(
        r#"<p>hello :blobcat:</p><p><span class="quote-inline">RE: <a href="{target_uri}">{target_uri}</a></span></p>"#
    );
    let stale = json!({
        "id": note_uri,
        "type": "Note",
        "attributedTo": author.uri,
        "published": "2026-01-01T00:00:00Z",
        "content": raw_content,
        "attachment": [{ "type": "Document", "url": attachment_url }]
    });
    crate::activitypub::ingest_note(&state, &author, &stale)
        .await
        .expect("store the stale note");
    let before = statuses::by_uri(&pool, &note_uri)
        .await
        .expect("look up stored status")
        .expect("stored status");
    assert!(
        before.content_html.contains("quote-inline"),
        "the stale row keeps the inline quote link"
    );
    let old_media = media::by_status(&pool, &before.id)
        .await
        .expect("read old media");
    assert_eq!(old_media.len(), 1);
    assert_eq!(old_media[0].content_type, "application/octet-stream");
    let media_id = old_media[0].id.clone();
    assert!(quotes::link(&pool, &before.id)
        .await
        .expect("read quote link")
        .is_none());

    let fresh = json!({
        "id": note_uri,
        "type": "Note",
        "attributedTo": author.uri,
        "published": "2026-01-01T00:00:00Z",
        "content": raw_content,
        "quoteUrl": target_uri,
        "attachment": [{
            "type": "Document",
            "mediaType": "image/webp",
            "url": attachment_url,
            "name": "the picture"
        }],
        "tag": [{
            "type": "Emoji",
            "name": ":blobcat:",
            "icon": { "type": "Image", "url": "https://misskey.test/emoji/blobcat.png" }
        }],
        "replies": { "totalItems": 3 },
        "likes": { "totalItems": 5 },
        "shares": { "totalItems": 2 }
    });
    let stored = revisit_outbox_note(&state, &author, &fresh).await;
    assert!(stored.is_none(), "an existing note is not counted as new");

    let after = statuses::by_uri(&pool, &note_uri)
        .await
        .expect("look up refreshed status")
        .expect("refreshed status");
    assert_eq!(after.id, before.id, "the status id is preserved");
    assert_eq!(
        after.created_at, before.created_at,
        "created_at is preserved"
    );
    assert!(
        !after.content_html.contains("quote-inline"),
        "the inline quote link is stripped"
    );
    assert!(!after.content.contains("RE:"));
    assert_eq!(after.remote_replies_count, Some(3));
    assert_eq!(after.remote_favourites_count, Some(5));
    assert_eq!(after.remote_reblogs_count, Some(2));

    let link = quotes::link(&pool, &after.id)
        .await
        .expect("read quote link")
        .expect("quote relation");
    assert_eq!(link.target_id.as_deref(), Some(target.id.as_str()));
    assert_eq!(link.quoted_uri, target_uri);

    let refreshed_media = media::by_status(&pool, &after.id)
        .await
        .expect("read refreshed media");
    assert_eq!(refreshed_media.len(), 1);
    assert_eq!(
        refreshed_media[0].id, media_id,
        "the media row keeps its id"
    );
    assert_eq!(refreshed_media[0].content_type, "image/webp");
    assert_eq!(refreshed_media[0].description, "the picture");

    assert_eq!(
        statuses::emojis_of(&pool, &after.id)
            .await
            .expect("read emojis"),
        vec![statuses::StatusEmoji {
            shortcode: "blobcat".to_owned(),
            url: "https://misskey.test/emoji/blobcat.png".to_owned(),
        }]
    );

    let edits_after_refresh = statuses::edits(&pool, &after.id).await.expect("read edits");
    assert!(revisit_outbox_note(&state, &author, &fresh).await.is_none());
    let repeated = statuses::by_uri(&pool, &note_uri)
        .await
        .expect("look up repeated refresh")
        .expect("repeated refresh");
    assert_eq!(repeated.id, after.id);
    assert_eq!(repeated.created_at, after.created_at);
    assert_eq!(
        repeated.edited_at, after.edited_at,
        "an identical revisit does not bump edited_at"
    );
    assert_eq!(
        statuses::edits(&pool, &after.id)
            .await
            .expect("read edits after repeat")
            .len(),
        edits_after_refresh.len(),
        "an identical revisit records no edit"
    );
}

#[sqlx::test(migrations = "../store/migrations")]
async fn an_outbox_note_owned_by_another_actor_is_left_untouched(pool: PgPool) {
    let state = test_state(pool.clone());
    let author = seed_remote_author(&pool).await;
    let other = seed_remote_account(&pool, "https://misskey.test/users/other", "other").await;
    let note_uri = format!(
        "https://misskey.test/notes/{}",
        nodus_server_core::Id::new()
    );
    let original = json!({
        "id": note_uri,
        "type": "Note",
        "attributedTo": author.uri,
        "published": "2026-01-04T00:00:00Z",
        "content": "<p>owned by coffee</p>"
    });
    crate::activitypub::ingest_note(&state, &author, &original)
        .await
        .expect("store the original note");
    let before = statuses::by_uri(&pool, &note_uri)
        .await
        .expect("look up stored status")
        .expect("stored status");

    let hijack = json!({
        "id": note_uri,
        "type": "Note",
        "attributedTo": other.uri,
        "published": "2026-01-04T00:00:00Z",
        "content": "<p>hijacked</p>"
    });
    let budget = Budget::start(Duration::from_secs(1));
    let quote_fetch = crate::quote::QuoteFetch::Follow {
        signer: None,
        budget: &budget,
    };
    assert!(
        crate::activitypub::refresh_note(&state, &other, &hijack, quote_fetch)
            .await
            .is_err(),
        "the refresh path rejects a note owned by another actor"
    );
    assert!(revisit_outbox_note(&state, &other, &hijack).await.is_none());

    let after = statuses::by_uri(&pool, &note_uri)
        .await
        .expect("look up stored status")
        .expect("stored status");
    assert_eq!(after.id, before.id);
    assert_eq!(after.account_id, author.id);
    assert_eq!(after.content, before.content);
    assert_eq!(after.content_html, before.content_html);
    assert_eq!(after.edited_at, before.edited_at);
}
