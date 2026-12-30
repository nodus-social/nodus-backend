//! Reference tracking and auto-prune of uploaded media.
//!
//! Every live holder is checked in one place (`media_refs`), and the prune worker removes
//! only uploads older than the 24-hour grace period that no holder still names.

use chrono::{DateTime, Duration, Utc};
use serde_json::json;
use sqlx::PgPool;

use nodus_server_core::Id;
use nodus_server_store::accounts::{self, NewAccount};
use nodus_server_store::link_previews;
use nodus_server_store::media::{self, MediaRow, VariantRow};

const RESTORE_PRUNED_ORIGINALS: &str =
    include_str!("../migrations/0102_restore_pruned_originals.sql");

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

#[sqlx::test(migrations = "./migrations")]
async fn deleted_custom_emoji_reference_is_released_and_media_pruned_after_grace(pool: PgPool) {
    let account = create_account(&pool, "emoji_owner").await;
    let old = Utc::now() - Duration::hours(48);
    let (old_id, old_digest) = fresh_upload("emoji_old");
    let (fresh_id, fresh_digest) = fresh_upload("emoji_fresh");
    insert_media(&pool, &old_id, &account, &old_digest, old).await;
    insert_media(&pool, &fresh_id, &account, &fresh_digest, Utc::now()).await;
    let host = "emoji.example";
    let old_shortcode = format!("old{}", Id::new()).to_lowercase();
    let fresh_shortcode = format!("fresh{}", Id::new()).to_lowercase();
    for (shortcode, media_id) in [(&old_shortcode, &old_id), (&fresh_shortcode, &fresh_id)] {
        sqlx::query(
            "INSERT INTO custom_emoji (shortcode, host, url, media_id) \
             VALUES ($1, $2, $3, $4)",
        )
        .bind(shortcode)
        .bind(host)
        .bind(format!("/media/{media_id}"))
        .bind(media_id)
        .execute(&pool)
        .await
        .expect("insert custom emoji");
        media::add_media_reference(
            &pool,
            media_id,
            media::HOLDER_CUSTOM_EMOJI,
            &format!("{host}:{shortcode}"),
        )
        .await
        .expect("record custom emoji reference");
    }

    let refs = media::references(&pool, &old_id)
        .await
        .expect("references")
        .expect("media row");
    assert!(refs.asset_referenced);
    let pruned = media::delete_expired_orphans(&pool)
        .await
        .expect("prune orphans");
    assert!(
        pruned.original_digests.is_empty(),
        "a live custom emoji holds its media"
    );

    sqlx::query("DELETE FROM custom_emoji WHERE host = $1 AND shortcode = ANY($2)")
        .bind(host)
        .bind([old_shortcode, fresh_shortcode])
        .execute(&pool)
        .await
        .expect("delete custom emoji rows");
    let refs = media::references(&pool, &old_id)
        .await
        .expect("references")
        .expect("media row");
    assert!(
        !refs.asset_referenced,
        "a deleted custom emoji is not a live holder"
    );

    let removed = media::prune_dangling_references(&pool)
        .await
        .expect("prune dangling references");
    assert_eq!(removed, 2, "both custom_emoji references are released");
    assert_eq!(
        media::prune_dangling_references(&pool)
            .await
            .expect("second prune"),
        0
    );

    let pruned = media::delete_expired_orphans(&pool)
        .await
        .expect("prune orphans");
    assert_eq!(pruned.original_digests, vec![old_digest]);
    assert!(media::by_id(&pool, &old_id)
        .await
        .expect("lookup")
        .is_none());
    assert!(
        media::by_id(&pool, &fresh_id)
            .await
            .expect("lookup")
            .is_some(),
        "the 24-hour grace window still protects a fresh upload"
    );
}

#[sqlx::test(migrations = "./migrations")]
async fn live_status_link_preview_keeps_media_after_url_cache_expires(pool: PgPool) {
    let account = create_account(&pool, "previews").await;
    let status = insert_status(&pool, &account).await;
    let old = Utc::now() - Duration::hours(48);
    let (image_id, image_digest) = fresh_upload("preview_image");
    let (favicon_id, favicon_digest) = fresh_upload("preview_favicon");
    insert_media(&pool, &image_id, &account, &image_digest, old).await;
    insert_media(&pool, &favicon_id, &account, &favicon_digest, old).await;
    let url = format!("https://example.test/page/{}", Id::new());
    let card = json!({
        "url": url,
        "kind": "link",
        "title": "Page",
        "image": format!("https://social.test/media/{image_id}"),
        "favicon": format!("/media/{favicon_id}")
    });
    link_previews::save(&pool, &status, &url, &card, false)
        .await
        .expect("save status preview");
    link_previews::save_url(&pool, &url, &card, false)
        .await
        .expect("save URL cache");
    let card_refs: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM media_reference \
          WHERE holder_kind = $1 AND holder_id = $2",
    )
    .bind(media::HOLDER_STATUS_LINK_PREVIEW)
    .bind(&status)
    .fetch_one(&pool)
    .await
    .expect("status preview reference count");
    assert_eq!(card_refs, 2, "save records status_link_preview references");
    for media_id in [&image_id, &favicon_id] {
        media::add_media_reference(&pool, media_id, media::HOLDER_LINK_PREVIEW_IMAGE, &url)
            .await
            .expect("record legacy link preview reference");
    }
    sqlx::query(
        "UPDATE link_preview_url SET fetched_at = now() - interval '8 days' WHERE url = $1",
    )
    .bind(&url)
    .execute(&pool)
    .await
    .expect("age URL cache");

    let (status_rows, url_rows) = link_previews::prune(&pool).await.expect("prune previews");
    assert_eq!(
        (status_rows, url_rows),
        (0, 1),
        "only the expired URL cache entry is removed"
    );
    let stored = link_previews::by_statuses(&pool, std::slice::from_ref(&status))
        .await
        .expect("read status preview");
    assert!(
        stored.contains_key(&status),
        "the live status card persists"
    );
    let refs = media::references(&pool, &image_id)
        .await
        .expect("references")
        .expect("media row");
    assert!(
        refs.asset_referenced,
        "the live status card holds the image"
    );
    assert_eq!(
        media::prune_dangling_references(&pool)
            .await
            .expect("prune dangling references"),
        0,
        "card-backed and URL-backed references survive cache expiry"
    );
    let pruned = media::delete_expired_orphans(&pool)
        .await
        .expect("prune orphans");
    assert!(
        pruned.original_digests.is_empty(),
        "media referenced by the live card is not pruned"
    );

    sqlx::query("UPDATE status SET deleted_at = now() WHERE id = $1")
        .bind(&status)
        .execute(&pool)
        .await
        .expect("soft delete status");
    let (status_rows, url_rows) = link_previews::prune(&pool).await.expect("prune previews");
    assert_eq!((status_rows, url_rows), (1, 0));
    assert_eq!(
        media::prune_dangling_references(&pool)
            .await
            .expect("prune dangling references"),
        0,
        "link_previews::prune already released every status preview reference"
    );
    let pruned = media::delete_expired_orphans(&pool)
        .await
        .expect("prune orphans");
    let mut digests = pruned.original_digests;
    digests.sort();
    let mut expected = vec![image_digest, favicon_digest];
    expected.sort();
    assert_eq!(digests, expected);
}

#[sqlx::test(migrations = "./migrations")]
async fn account_purge_preserves_shared_federated_media_owned_by_purged_account(pool: PgPool) {
    let leaving = create_account(&pool, "leaving_owner").await;
    let survivor = create_account(&pool, "surviving_consumer").await;
    let survivor_status = insert_status(&pool, &survivor).await;
    let old = Utc::now() - Duration::hours(48);
    let (shared_id, shared_digest) = fresh_upload("shared_federated");
    let (own_id, own_digest) = fresh_upload("own_upload");
    insert_media(&pool, &shared_id, &leaving, &shared_digest, old).await;
    insert_media(&pool, &own_id, &leaving, &own_digest, old).await;
    let remote_url = format!("https://remote.test/media/{}png", Id::new());
    media::record_federated_media_source(&pool, &remote_url, &shared_id)
        .await
        .expect("record federated source");
    media::add_media_reference(
        &pool,
        &shared_id,
        media::HOLDER_STATUS_EMOJI,
        &survivor_status,
    )
    .await
    .expect("survivor status uses shared media");
    let library_id = Id::new().to_string();
    sqlx::query(
        "INSERT INTO library (id, account_id, slug, name, format, cover_media_id) \
         VALUES ($1, $2, 'shared', 'Shared', 'comic', $3)",
    )
    .bind(&library_id)
    .bind(&leaving)
    .bind(&shared_id)
    .execute(&pool)
    .await
    .expect("leaving account library cover uses shared media");

    accounts::request_deletion(&pool, &leaving, Utc::now() - Duration::seconds(1))
        .await
        .expect("request deletion")
        .expect("local account");
    let erased = accounts::purge_due(&pool, 100).await.expect("purge");
    assert_eq!(erased, 1);

    let shared = media::by_id(&pool, &shared_id)
        .await
        .expect("lookup shared")
        .expect("shared federated media survives the purge");
    assert_ne!(
        shared.account_id, leaving,
        "ownership moved off the purged account"
    );
    assert_eq!(
        media::federated_media_by_url(&pool, &remote_url)
            .await
            .expect("federated source lookup"),
        Some(shared_id.clone()),
        "the shared federated URL mapping survives"
    );
    assert!(
        media::by_id(&pool, &own_id)
            .await
            .expect("lookup own")
            .is_none(),
        "the leaving account's unshared upload is erased"
    );
    let refs = media::references(&pool, &shared_id)
        .await
        .expect("references")
        .expect("media row");
    assert!(refs.asset_referenced);
    let cover: Option<String> =
        sqlx::query_scalar("SELECT cover_media_id FROM library WHERE id = $1")
            .bind(&library_id)
            .fetch_one(&pool)
            .await
            .expect("library cover lookup");
    assert_eq!(
        cover, None,
        "the leaving account's library cover is cleared before reassigning ownership"
    );
}

#[sqlx::test(migrations = "./migrations")]
async fn hard_account_purge_does_not_cascade_shared_federated_media(pool: PgPool) {
    let leaving = create_account(&pool, "hard_leaving").await;
    let survivor = create_account(&pool, "hard_survivor").await;
    let survivor_status = insert_status(&pool, &survivor).await;
    let old = Utc::now() - Duration::hours(48);
    let (shared_id, shared_digest) = fresh_upload("hard_shared");
    insert_media(&pool, &shared_id, &leaving, &shared_digest, old).await;
    let remote_url = format!("https://remote.test/media/{}png", Id::new());
    media::record_federated_media_source(&pool, &remote_url, &shared_id)
        .await
        .expect("record federated source");
    media::add_media_reference(
        &pool,
        &shared_id,
        media::HOLDER_STATUS_EMOJI,
        &survivor_status,
    )
    .await
    .expect("survivor status uses shared media");

    assert!(accounts::purge(&pool, &leaving).await.expect("hard purge"));
    let shared = media::by_id(&pool, &shared_id)
        .await
        .expect("lookup shared")
        .expect("shared media must survive ON DELETE CASCADE");
    assert_ne!(shared.account_id, leaving);
    assert_eq!(
        media::references(&pool, &shared_id)
            .await
            .expect("references")
            .expect("media row")
            .status_id,
        None
    );
    assert_eq!(
        media::federated_media_by_url(&pool, &remote_url)
            .await
            .expect("federated source lookup"),
        Some(shared_id.clone()),
        "the shared federated URL mapping survives the cascade"
    );
    assert!(
        sqlx::query_scalar::<_, bool>("SELECT EXISTS (SELECT 1 FROM status WHERE id = $1)")
            .bind(&survivor_status)
            .fetch_one(&pool)
            .await
            .expect("survivor status lookup"),
        "the surviving account's status is untouched"
    );
}

#[sqlx::test(migrations = "./migrations")]
async fn remote_meta_orphans_are_pruned_while_live_remote_stays(pool: PgPool) {
    let account = create_account(&pool, "remote_meta").await;
    let old = Utc::now() - Duration::hours(48);
    let live_status = insert_status(&pool, &account).await;
    let (live_id, live_digest) = fresh_upload("remote_live");
    let (old_orphan_id, old_orphan_digest) = fresh_upload("remote_orphan_old");
    let (fresh_orphan_id, fresh_orphan_digest) = fresh_upload("remote_orphan_fresh");
    insert_media(&pool, &live_id, &account, &live_digest, old).await;
    insert_media(&pool, &old_orphan_id, &account, &old_orphan_digest, old).await;
    insert_media(
        &pool,
        &fresh_orphan_id,
        &account,
        &fresh_orphan_digest,
        Utc::now(),
    )
    .await;
    sqlx::query("UPDATE media_attachment SET remote = true WHERE id = ANY($1)")
        .bind(vec![&live_id, &old_orphan_id, &fresh_orphan_id])
        .execute(&pool)
        .await
        .expect("mark remote");
    media::attach(
        &pool,
        std::slice::from_ref(&live_id),
        &account,
        &live_status,
    )
    .await
    .expect("attach remote to live status");

    assert_eq!(
        media::delete_expired_remote_orphans(&pool)
            .await
            .expect("prune remote orphans"),
        1
    );
    assert!(media::by_id(&pool, &old_orphan_id)
        .await
        .expect("lookup old orphan")
        .is_none());
    assert!(
        media::by_id(&pool, &live_id)
            .await
            .expect("lookup live")
            .is_some(),
        "remote metadata attached to a live status survives"
    );
    assert!(
        media::by_id(&pool, &fresh_orphan_id)
            .await
            .expect("lookup fresh orphan")
            .is_some(),
        "the 24-hour grace window protects a fresh orphan"
    );

    sqlx::query("UPDATE status SET deleted_at = now() WHERE id = $1")
        .bind(&live_status)
        .execute(&pool)
        .await
        .expect("soft delete live status");
    sqlx::query(
        "UPDATE media_attachment SET created_at = now() - interval '48 hours' WHERE id = $1",
    )
    .bind(&fresh_orphan_id)
    .execute(&pool)
    .await
    .expect("age fresh orphan");
    assert_eq!(
        media::delete_expired_remote_orphans(&pool)
            .await
            .expect("prune remote orphans after status deletion"),
        2,
        "the soft-deleted status releases its remote metadata too"
    );
}

#[sqlx::test(migrations = "./migrations")]
async fn holder_kind_constraint_accepts_known_kinds_and_rejects_unknown(pool: PgPool) {
    let account = create_account(&pool, "holder_kinds").await;
    let (media_id, media_digest) = fresh_upload("holder_kinds");
    insert_media(&pool, &media_id, &account, &media_digest, Utc::now()).await;
    for kind in [
        media::HOLDER_STATUS_EMOJI,
        media::HOLDER_STATUS_REACTION_EMOJI,
        media::HOLDER_ACCOUNT_EMOJI,
        media::HOLDER_ACCOUNT_ROLE_ICON,
        media::HOLDER_ACCOUNT_DECORATION,
        media::HOLDER_LINK_PREVIEW_IMAGE,
        media::HOLDER_CUSTOM_EMOJI,
        media::HOLDER_STATUS_LINK_PREVIEW,
    ] {
        media::add_media_reference(&pool, &media_id, kind, &format!("holder-{kind}"))
            .await
            .unwrap_or_else(|error| panic!("{kind} must be accepted: {error}"));
    }
    let rejected = media::add_media_reference(&pool, &media_id, "not_a_holder", "holder-bad").await;
    assert!(
        rejected.is_err(),
        "unknown holder kinds must violate the CHECK constraint"
    );
    let constraint: bool = sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM pg_constraint \
          WHERE conname = 'media_reference_holder_kind_check')",
    )
    .fetch_one(&pool)
    .await
    .expect("constraint lookup");
    assert!(constraint);
}

#[sqlx::test(migrations = "./migrations")]
async fn restore_pruned_originals_only_resets_local_rows_with_real_digests(pool: PgPool) {
    let account = create_account(&pool, "restore_originals").await;
    let now = Utc::now();
    let local_id = Id::new().to_string();
    let local_digest = format!("digest-{local_id}");
    let remote_id = Id::new().to_string();
    let remote_digest = format!("remote:{remote_id}");
    let synthetic_local_id = Id::new().to_string();
    let synthetic_local_digest = format!("remote:legacy:{synthetic_local_id}");
    insert_media(&pool, &local_id, &account, &local_digest, now).await;
    insert_media(&pool, &remote_id, &account, &remote_digest, now).await;
    insert_media(
        &pool,
        &synthetic_local_id,
        &account,
        &synthetic_local_digest,
        now,
    )
    .await;
    sqlx::query("UPDATE media_attachment SET original_pruned = true, remote = true WHERE id = $1")
        .bind(&remote_id)
        .execute(&pool)
        .await
        .expect("mark remote row");
    sqlx::query("UPDATE media_attachment SET original_pruned = true WHERE id = ANY($1)")
        .bind(vec![local_id.clone(), synthetic_local_id.clone()])
        .execute(&pool)
        .await
        .expect("mark local rows pruned");

    sqlx::raw_sql(RESTORE_PRUNED_ORIGINALS)
        .execute(&pool)
        .await
        .expect("run restore migration");

    let local = media::by_id(&pool, &local_id)
        .await
        .expect("lookup local")
        .expect("local row");
    assert!(
        !local.original_pruned,
        "a local row with a real digest is restored"
    );
    let remote = media::by_id(&pool, &remote_id)
        .await
        .expect("lookup remote")
        .expect("remote row");
    assert!(
        remote.original_pruned,
        "a remote placeholder row never held local bytes"
    );
    let synthetic_local = media::by_id(&pool, &synthetic_local_id)
        .await
        .expect("lookup synthetic local")
        .expect("synthetic local row");
    assert!(
        synthetic_local.original_pruned,
        "a synthetic remote digest has no local original to restore"
    );
}
