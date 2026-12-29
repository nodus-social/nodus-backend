use super::*;
use crate::accounts::{self, NewAccount};
use nodus_server_core::Id;

#[sqlx::test(migrations = "./migrations")]
async fn replace_variants_supports_multiple_compressed_video_renditions(pool: PgPool) {
    let pool = &pool;

    let username = format!("media_test_{}", Id::new());
    let account = accounts::insert(
        pool,
        &NewAccount {
            username: &username,
            display_name: "Media Test",
            note: "",
            bot: false,
            locked: false,
        },
    )
    .await
    .expect("insert account");

    let media_id = Id::new().to_string();
    let now = Utc::now();
    insert(
        pool,
        &MediaRow {
            id: media_id.clone(),
            account_id: account.id.clone(),
            status_id: None,
            digest: format!("digest-{media_id}"),
            content_type: "video/mp4".to_owned(),
            size: 1024,
            width: Some(1280),
            height: Some(720),
            blurhash: None,
            description: String::new(),
            sensitive: false,
            lossless: false,
            processing_state: "processing".to_owned(),
            processing_progress: 50,
            processing_error: None,
            original_pruned: false,
            remote: false,
            content_hash: None,
            perceptual_hash: None,
            quarantine_state: "none".to_owned(),
            quarantine_set: None,
            remote_url: None,
            created_at: now,
        },
    )
    .await
    .expect("insert media");

    let rows = vec![
        VariantRow {
            media_id: media_id.clone(),
            layer: "preview".to_owned(),
            max_edge: 1280,
            object_key: format!("media/{media_id}/preview/p"),
            content_type: "video/webm".to_owned(),
            digest: "digest-preview".to_owned(),
            size: 100,
            width: None,
            height: None,
            expires_at: None,
            created_at: now,
        },
        VariantRow {
            media_id: media_id.clone(),
            layer: "compressed".to_owned(),
            max_edge: 360,
            object_key: format!("media/{media_id}/compressed/360"),
            content_type: "video/webm".to_owned(),
            digest: "digest-360".to_owned(),
            size: 200,
            width: None,
            height: None,
            expires_at: Some(now + chrono::Duration::hours(72)),
            created_at: now,
        },
        VariantRow {
            media_id: media_id.clone(),
            layer: "compressed".to_owned(),
            max_edge: 720,
            object_key: format!("media/{media_id}/compressed/720"),
            content_type: "video/webm".to_owned(),
            digest: "digest-720".to_owned(),
            size: 400,
            width: None,
            height: None,
            expires_at: Some(now + chrono::Duration::hours(72)),
            created_at: now,
        },
        VariantRow {
            media_id: media_id.clone(),
            layer: "compressed".to_owned(),
            max_edge: 1080,
            object_key: format!("media/{media_id}/compressed/1080"),
            content_type: "video/webm".to_owned(),
            digest: "digest-1080".to_owned(),
            size: 800,
            width: None,
            height: None,
            expires_at: Some(now + chrono::Duration::hours(72)),
            created_at: now,
        },
        VariantRow {
            media_id: media_id.clone(),
            layer: "lossless".to_owned(),
            max_edge: i64::from(u32::MAX),
            object_key: format!("media/{media_id}/lossless/orig"),
            content_type: "video/mp4".to_owned(),
            digest: "digest-lossless".to_owned(),
            size: 1024,
            width: None,
            height: None,
            expires_at: None,
            created_at: now,
        },
    ];

    replace_variants(pool, &media_id, &rows)
        .await
        .expect("replace_variants should allow multiple compressed renditions");

    let stored = variants(pool, &media_id).await.expect("variants");
    assert_eq!(stored.len(), 5);
    let best_compressed = variant(pool, &media_id, "compressed")
        .await
        .expect("variant")
        .expect("compressed variant");
    assert_eq!(best_compressed.max_edge, 1080);
    assert_eq!(best_compressed.digest, "digest-1080");

    let _ = sqlx::query("DELETE FROM account WHERE id = $1")
        .bind(&account.id)
        .execute(pool)
        .await;
}

#[sqlx::test(migrations = "./migrations")]
async fn a_profile_picture_is_not_an_unreferenced_upload(pool: PgPool) {
    let pool = &pool;

    let username = format!("media_face_{}", Id::new());
    let account = accounts::insert(
        pool,
        &NewAccount {
            username: &username,
            display_name: "Face Test",
            note: "",
            bot: false,
            locked: false,
        },
    )
    .await
    .expect("insert account");

    let face = Id::new().to_string();
    let upload = Id::new().to_string();
    let old = Utc::now() - chrono::Duration::hours(48);
    for id in [&face, &upload] {
        insert(
            pool,
            &MediaRow {
                id: id.clone(),
                account_id: account.id.clone(),
                status_id: None,
                digest: format!("digest-{id}"),
                content_type: "image/png".to_owned(),
                size: 512,
                width: Some(400),
                height: Some(400),
                blurhash: None,
                description: String::new(),
                sensitive: false,
                lossless: false,
                processing_state: "ready".to_owned(),
                processing_progress: 100,
                processing_error: None,
                original_pruned: false,
                remote: false,
                content_hash: None,
                perceptual_hash: None,
                quarantine_state: "none".to_owned(),
                quarantine_set: None,
                remote_url: None,
                created_at: old,
            },
        )
        .await
        .expect("insert media");
    }
    sqlx::query("UPDATE account SET avatar_ref = $1 WHERE id = $2")
        .bind(format!("{face}/preview"))
        .bind(&account.id)
        .execute(pool)
        .await
        .expect("set the avatar");

    let pruned = delete_expired_orphans(pool)
        .await
        .expect("delete_expired_orphans");

    assert_eq!(pruned.original_digests, vec![format!("digest-{upload}")]);
    assert!(
        by_id(pool, &face).await.expect("by_id").is_some(),
        "the picture the profile points at must survive the prune"
    );

    let _ = sqlx::query("DELETE FROM account WHERE id = $1")
        .bind(&account.id)
        .execute(pool)
        .await;
}

#[sqlx::test(migrations = "./migrations")]
async fn update_remote_metadata_refreshes_fields_without_changing_the_id(pool: PgPool) {
    let pool = &pool;
    let account = accounts::insert(
        pool,
        &NewAccount {
            username: &format!("media_refresh_{}", Id::new()),
            display_name: "Media Refresh",
            note: "",
            bot: false,
            locked: false,
        },
    )
    .await
    .expect("insert account");
    let status_id = Id::new().to_string();
    crate::statuses::create(
        pool,
        &crate::statuses::NewStatus {
            id: &status_id,
            account_id: &account.id,
            content: "post",
            content_html: "<p>post</p>",
            content_source: Some("post"),
            content_format: "html",
            spoiler_text: "",
            visibility: "public",
            sensitive: false,
            in_reply_to_id: None,
            in_reply_to_account_id: None,
            reblog_of_id: None,
            language: None,
        },
        &[],
        &[],
        &[],
    )
    .await
    .expect("create status");
    let url = "https://misskey.test/files/abc.webp";
    replace_remote(
        pool,
        &status_id,
        &account.id,
        false,
        &[RemoteAttachment {
            url,
            content_type: "application/octet-stream".to_owned(),
            description: "",
            width: None,
            height: None,
            blurhash: None,
            sensitive: false,
        }],
    )
    .await
    .expect("store remote attachment");
    let before = by_status(pool, &status_id).await.expect("read attachments");
    assert_eq!(before.len(), 1);
    let media_id = before[0].id.clone();

    let updated = update_remote_metadata(
        pool,
        &status_id,
        true,
        &[RemoteAttachment {
            url,
            content_type: "image/webp".to_owned(),
            description: "a picture",
            width: Some(640),
            height: Some(480),
            blurhash: Some("LEHV6nWB2yk8pyo0adR*.7kCMdnj"),
            sensitive: false,
        }],
    )
    .await
    .expect("refresh remote metadata");
    assert_eq!(updated, 1);

    let after = by_status(pool, &status_id).await.expect("read attachments");
    assert_eq!(after.len(), 1, "the media row must not be replaced");
    assert_eq!(after[0].id, media_id, "the media row keeps its id");
    assert_eq!(after[0].content_type, "image/webp");
    assert_eq!(after[0].description, "a picture");
    assert!(after[0].sensitive);
    assert_eq!(after[0].width, Some(640));
    assert_eq!(after[0].height, Some(480));
    assert_eq!(
        after[0].blurhash.as_deref(),
        Some("LEHV6nWB2yk8pyo0adR*.7kCMdnj")
    );
    assert_eq!(after[0].remote_url.as_deref(), Some(url));

    let _ = sqlx::query("DELETE FROM account WHERE id = $1")
        .bind(&account.id)
        .execute(pool)
        .await;
}
