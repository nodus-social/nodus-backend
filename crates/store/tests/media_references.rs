//! Reference tracking and auto-prune of uploaded media.
//!
//! Every live holder is checked in one place (`media_refs`), and the prune worker removes
//! only uploads older than the 24-hour grace period that no holder still names.

use chrono::{DateTime, Duration, Utc};
use serde_json::json;
use sqlx::PgPool;

use nodus_server_core::Id;
use nodus_server_store::accounts::{self, NewAccount};
use nodus_server_store::media::{self, MediaRow, VariantRow};

async fn create_account(pool: &PgPool, label: &str) -> String {
    let username = format!("{label}_{}", Id::new());
    accounts::insert(
        pool,
        &NewAccount {
            username: &username,
            display_name: label,
            note: "",
            bot: false,
            locked: false,
        },
    )
    .await
    .expect("insert account")
    .id
}

async fn insert_media(
    pool: &PgPool,
    id: &str,
    account_id: &str,
    digest: &str,
    created_at: DateTime<Utc>,
) {
    media::insert(
        pool,
        &MediaRow {
            id: id.to_owned(),
            account_id: account_id.to_owned(),
            status_id: None,
            digest: digest.to_owned(),
            content_type: "image/png".to_owned(),
            size: 512,
            width: Some(64),
            height: Some(64),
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
            created_at,
        },
    )
    .await
    .expect("insert media");
}

fn fresh_upload(label: &str) -> (String, String) {
    let id = format!("{label}-{}", Id::new());
    (id.clone(), format!("digest-{id}"))
}

async fn insert_status(pool: &PgPool, account_id: &str) -> String {
    let id = Id::new().to_string();
    sqlx::query("INSERT INTO status (id, account_id, visibility) VALUES ($1, $2, 'public')")
        .bind(&id)
        .bind(account_id)
        .execute(pool)
        .await
        .expect("insert status");
    id
}

#[sqlx::test(migrations = "./migrations")]
async fn an_unreferenced_upload_is_pruned_after_the_grace_window_with_its_digests(pool: PgPool) {
    let account = create_account(&pool, "prune").await;
    let old = Utc::now() - Duration::hours(48);
    let (old_id, old_digest) = fresh_upload("old");
    let (young_id, young_digest) = fresh_upload("young");
    insert_media(&pool, &old_id, &account, &old_digest, old).await;
    insert_media(&pool, &young_id, &account, &young_digest, Utc::now()).await;
    let now = Utc::now();
    media::replace_variants(
        &pool,
        &old_id,
        &[VariantRow {
            media_id: old_id.clone(),
            layer: "compressed".to_owned(),
            max_edge: 360,
            object_key: format!("media/{old_id}/compressed/360"),
            content_type: "image/png".to_owned(),
            digest: format!("{old_digest}-variant"),
            size: 128,
            width: Some(32),
            height: Some(32),
            expires_at: None,
            created_at: now,
        }],
    )
    .await
    .expect("insert variant");

    let pruned = media::delete_expired_orphans(&pool)
        .await
        .expect("prune orphans");

    assert_eq!(pruned.original_digests, vec![old_digest]);
    assert_eq!(
        pruned.variant_digests,
        vec![format!("digest-{old_id}-variant")]
    );
    assert!(media::by_id(&pool, &old_id)
        .await
        .expect("lookup")
        .is_none());
    assert!(
        media::by_id(&pool, &young_id)
            .await
            .expect("lookup")
            .is_some(),
        "the 24-hour grace window keeps a fresh upload"
    );
    assert!(media::variants(&pool, &old_id)
        .await
        .expect("variants")
        .is_empty());
}

#[sqlx::test(migrations = "./migrations")]
async fn live_status_references_survive_while_a_deleted_status_upload_is_pruned(pool: PgPool) {
    let account = create_account(&pool, "statuses").await;
    let old = Utc::now() - Duration::hours(48);
    let (live_id, live_digest) = fresh_upload("live");
    let (deleted_id, deleted_digest) = fresh_upload("deleted");
    insert_media(&pool, &live_id, &account, &live_digest, old).await;
    insert_media(&pool, &deleted_id, &account, &deleted_digest, old).await;

    let live_status = insert_status(&pool, &account).await;
    let deleted_status = insert_status(&pool, &account).await;
    media::attach(
        &pool,
        std::slice::from_ref(&live_id),
        &account,
        &live_status,
    )
    .await
    .expect("attach live status");
    media::attach(
        &pool,
        std::slice::from_ref(&deleted_id),
        &account,
        &deleted_status,
    )
    .await
    .expect("attach deleted status");
    sqlx::query("UPDATE status SET deleted_at = now() WHERE id = $1")
        .bind(&deleted_status)
        .execute(&pool)
        .await
        .expect("soft-delete status");

    let pruned = media::delete_expired_orphans(&pool)
        .await
        .expect("prune orphans");

    assert_eq!(pruned.original_digests, vec![deleted_digest]);
    assert!(
        media::by_id(&pool, &live_id)
            .await
            .expect("lookup")
            .is_some(),
        "a media attachment of a live status is referenced"
    );
    assert!(
        media::by_id(&pool, &deleted_id)
            .await
            .expect("lookup")
            .is_none(),
        "a deleted status must not hold its media forever"
    );
}

#[sqlx::test(migrations = "./migrations")]
async fn profile_banner_and_library_references_survive_prune(pool: PgPool) {
    let account = create_account(&pool, "holders").await;
    let old = Utc::now() - Duration::hours(48);
    let (avatar_id, _) = fresh_upload("avatar");
    let (header_id, _) = fresh_upload("header");
    let (style_id, _) = fresh_upload("style");
    let (private_id, _) = fresh_upload("private");
    let (cover_id, _) = fresh_upload("cover");
    let (orphan_id, orphan_digest) = fresh_upload("orphan");
    for (id, digest) in [
        (&avatar_id, format!("digest-{avatar_id}")),
        (&header_id, format!("digest-{header_id}")),
        (&style_id, format!("digest-{style_id}")),
        (&private_id, format!("digest-{private_id}")),
        (&cover_id, format!("digest-{cover_id}")),
        (&orphan_id, orphan_digest.clone()),
    ] {
        insert_media(&pool, id, &account, &digest, old).await;
    }
    let private_metadata = json!({
        "nodus-top-banner": {
            "segments": [{ "media_id": private_id.clone(), "url": "/media/private" }]
        }
    });
    sqlx::query(
        "UPDATE account SET avatar_ref = $1, header_ref = $2, client_metadata = $3 WHERE id = $4",
    )
    .bind(format!("{avatar_id}/avatar"))
    .bind(format!("{header_id}/header"))
    .bind(private_metadata)
    .bind(&account)
    .execute(&pool)
    .await
    .expect("set profile references");
    let regions = json!({
        "top": { "slots": [{ "url": "/media/style", "media_id": style_id.clone() }] },
        "left": { "slots": [] },
        "right": { "slots": [] }
    });
    sqlx::query("INSERT INTO account_style_public (account_id, regions) VALUES ($1, $2)")
        .bind(&account)
        .bind(regions)
        .execute(&pool)
        .await
        .expect("publish style");
    let library_id = Id::new().to_string();
    sqlx::query(
        "INSERT INTO library (id, account_id, slug, name, format, cover_media_id) \
         VALUES ($1, $2, 'reads', 'Reads', 'comic', $3)",
    )
    .bind(&library_id)
    .bind(&account)
    .bind(&cover_id)
    .execute(&pool)
    .await
    .expect("create library cover");

    let pruned = media::delete_expired_orphans(&pool)
        .await
        .expect("prune orphans");

    assert_eq!(pruned.original_digests, vec![orphan_digest]);
    for held in [&avatar_id, &header_id, &style_id, &private_id, &cover_id] {
        assert!(
            media::by_id(&pool, held).await.expect("lookup").is_some(),
            "{held} is still named by a live holder"
        );
    }
    let refs = media::references(&pool, &private_id)
        .await
        .expect("references")
        .expect("media row");
    assert!(refs.private_style);
    assert!(refs.is_referenced());
    let cover_refs = media::references(&pool, &cover_id)
        .await
        .expect("references")
        .expect("media row");
    assert_eq!(cover_refs.library_id.as_deref(), Some(library_id.as_str()));
}

#[sqlx::test(migrations = "./migrations")]
async fn remote_attachments_and_scheduled_posts_follow_the_reference_rule(pool: PgPool) {
    let account = create_account(&pool, "remote_schedule").await;
    let old = Utc::now() - Duration::hours(48);
    let (remote_id, remote_digest) = fresh_upload("remote");
    let (scheduled_id, scheduled_digest) = fresh_upload("scheduled");
    let (orphan_id, orphan_digest) = fresh_upload("local_orphan");
    insert_media(&pool, &remote_id, &account, &remote_digest, old).await;
    sqlx::query("UPDATE media_attachment SET remote = true WHERE id = $1")
        .bind(&remote_id)
        .execute(&pool)
        .await
        .expect("mark remote");
    insert_media(&pool, &scheduled_id, &account, &scheduled_digest, old).await;
    insert_media(&pool, &orphan_id, &account, &orphan_digest, old).await;
    let schedule_id = Id::new().to_string();
    let params = json!({
        "text": "later",
        "visibility": "public",
        "media_ids": [scheduled_id.clone()]
    });
    sqlx::query(
        "INSERT INTO scheduled_status (id, account_id, scheduled_at, params) \
         VALUES ($1, $2, now() + interval '1 day', $3)",
    )
    .bind(&schedule_id)
    .bind(&account)
    .bind(params)
    .execute(&pool)
    .await
    .expect("schedule post");

    let pruned = media::delete_expired_orphans(&pool)
        .await
        .expect("prune orphans");

    assert_eq!(pruned.original_digests, vec![orphan_digest]);
    assert!(
        media::by_id(&pool, &remote_id)
            .await
            .expect("lookup")
            .is_some(),
        "remote attachments are never pruned as local blobs"
    );
    assert!(
        media::by_id(&pool, &scheduled_id)
            .await
            .expect("lookup")
            .is_some(),
        "a queued post still names its upload"
    );
    let refs = media::references(&pool, &scheduled_id)
        .await
        .expect("references")
        .expect("media row");
    assert_eq!(refs.scheduled_id.as_deref(), Some(schedule_id.as_str()));
}
