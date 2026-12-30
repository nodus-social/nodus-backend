//! Deleting what nobody references any more.
//!
//! The rule that decides what is junk lives in the store; this decides which files on
//! disk lost their last reference, so a digest shared by two posts survives as long as
//! either of them does.

use std::path::{Path, PathBuf};

use nodus_server_store::{media, Store};

#[must_use]
pub fn media_dir() -> PathBuf {
    std::env::var_os("NODUS_MEDIA_DIR").map_or_else(|| PathBuf::from("./media"), PathBuf::from)
}

#[must_use]
pub fn variants_dir() -> PathBuf {
    std::env::var_os("NODUS_MEDIA_VARIANTS_DIR")
        .map_or_else(|| media_dir().join("variants"), PathBuf::from)
}

async fn remove_unreferenced_variants(
    pool: &sqlx::PgPool,
    variants_root: &Path,
    digests: Vec<String>,
) {
    for digest in digests {
        if !media::variant_digest_referenced(pool, &digest)
            .await
            .unwrap_or(true)
        {
            let _ = tokio::fs::remove_file(variants_root.join(&digest)).await;
        }
    }
}

async fn remove_unreferenced_originals(
    pool: &sqlx::PgPool,
    media_root: &Path,
    digests: Vec<String>,
) {
    for digest in digests {
        if !media::original_digest_referenced(pool, &digest)
            .await
            .unwrap_or(true)
        {
            let _ = tokio::fs::remove_file(media_root.join(&digest)).await;
        }
    }
}

/// One pass over everything that expires.
pub async fn prune_media(store: &Store) {
    prune_media_in(store, &media_dir(), &variants_dir()).await;
}

/// One pass with explicit roots, so a test can own the directories it inspects.
pub async fn prune_media_in(store: &Store, media_root: &Path, variants_root: &Path) {
    let pool = store.pool();
    match media::delete_expired_variants(pool).await {
        Ok(digests) => remove_unreferenced_variants(pool, variants_root, digests).await,
        Err(error) => tracing::warn!(%error, "could not prune media variants"),
    }
    match media::prune_dangling_references(pool).await {
        Ok(0) => {}
        Ok(count) => tracing::info!(references = count, "pruned dangling media references"),
        Err(error) => tracing::warn!(%error, "could not prune dangling media references"),
    }
    match media::delete_expired_remote_orphans(pool).await {
        Ok(0) => {}
        Ok(count) => tracing::info!(
            attachments = count,
            "pruned unreferenced remote media metadata"
        ),
        Err(error) => tracing::warn!(%error, "could not prune remote media metadata"),
    }
    match media::delete_expired_orphans(pool).await {
        Ok(pruned) => {
            if !pruned.original_digests.is_empty() || !pruned.variant_digests.is_empty() {
                tracing::info!(
                    attachments = pruned.original_digests.len(),
                    variants = pruned.variant_digests.len(),
                    "pruned unreferenced media"
                );
            }
            remove_unreferenced_variants(pool, variants_root, pruned.variant_digests).await;
            remove_unreferenced_originals(pool, media_root, pruned.original_digests).await;
        }
        Err(error) => tracing::warn!(%error, "could not prune unreferenced media"),
    }

    let auth = nodus_auth::store::PgAuthStore::new(pool.clone());
    if let Err(error) = auth.delete_expired_sessions().await {
        tracing::warn!(%error, "could not prune expired auth sessions");
    }
    if let Err(error) = auth
        .prune_known_networks(nodus_auth::security::KNOWN_NETWORK_RETENTION_DAYS)
        .await
    {
        tracing::warn!(%error, "could not prune stale known login networks");
    }
    if let Err(error) = auth.delete_expired_codes().await {
        tracing::warn!(%error, "could not prune expired oauth codes");
    }
    if let Err(error) = nodus_server_store::miauth::delete_expired(pool).await {
        tracing::warn!(%error, "could not prune expired miauth sessions");
    }
}

#[cfg(test)]
mod tests {
    use super::prune_media_in;
    use nodus_server_core::Id;
    use nodus_server_store::accounts::{self, NewAccount};
    use nodus_server_store::media::{self, MediaRow, VariantRow};
    use nodus_server_store::Store;
    use sqlx::types::chrono::Utc;
    use sqlx::PgPool;

    async fn account(pool: &PgPool, label: &str) -> String {
        accounts::insert(
            pool,
            &NewAccount {
                username: &format!("{label}_{}", Id::new()),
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

    fn row(id: &str, account_id: &str, status_id: Option<&str>, digest: &str) -> MediaRow {
        MediaRow {
            id: id.to_owned(),
            account_id: account_id.to_owned(),
            status_id: status_id.map(str::to_owned),
            digest: digest.to_owned(),
            content_type: "image/png".to_owned(),
            size: 16,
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
            remote_url: None,
            content_hash: None,
            perceptual_hash: None,
            quarantine_state: "none".to_owned(),
            quarantine_set: None,
            created_at: Utc::now(),
        }
    }

    #[sqlx::test(migrations = "../store/migrations")]
    async fn a_referenced_original_survives_the_hourly_prune_regardless_of_age(pool: PgPool) {
        let account_id = account(&pool, "runtime_ref").await;
        let status_id = Id::new().to_string();
        sqlx::query("INSERT INTO status (id, account_id, visibility) VALUES ($1, $2, 'public')")
            .bind(&status_id)
            .bind(&account_id)
            .execute(&pool)
            .await
            .expect("insert status");
        let media_id = Id::new().to_string();
        let digest = format!("digest-{media_id}");
        media::insert(
            &pool,
            &row(&media_id, &account_id, Some(&status_id), &digest),
        )
        .await
        .expect("insert media");
        sqlx::query(
            "UPDATE media_attachment SET created_at = now() - interval '48 hours' WHERE id = $1",
        )
        .bind(&media_id)
        .execute(&pool)
        .await
        .expect("age media");

        let root = std::env::temp_dir().join(format!("nodus-runtime-media-{media_id}"));
        let variants = root.join("variants");
        tokio::fs::create_dir_all(&variants)
            .await
            .expect("media root");
        let bytes = b"original bytes";
        tokio::fs::write(root.join(&digest), bytes)
            .await
            .expect("seed original");

        let store = Store::from_pool(pool.clone());
        prune_media_in(&store, &root, &variants).await;

        let surviving = media::by_id(&pool, &media_id)
            .await
            .expect("lookup")
            .expect("a referenced attachment survives the hourly prune");
        assert!(
            !surviving.original_pruned,
            "a referenced original must not be marked pruned by age"
        );
        assert_eq!(
            tokio::fs::read(root.join(&digest))
                .await
                .expect("the original blob survives"),
            bytes
        );
        let _ = tokio::fs::remove_dir_all(&root).await;
    }

    #[sqlx::test(migrations = "../store/migrations")]
    async fn an_unreferenced_old_attachment_and_its_variant_are_pruned(pool: PgPool) {
        let account_id = account(&pool, "runtime_orphan").await;
        let media_id = Id::new().to_string();
        let digest = format!("digest-{media_id}");
        let variant_digest = format!("digest-{media_id}-preview");
        media::insert(&pool, &row(&media_id, &account_id, None, &digest))
            .await
            .expect("insert media");
        sqlx::query(
            "UPDATE media_attachment SET created_at = now() - interval '48 hours' WHERE id = $1",
        )
        .bind(&media_id)
        .execute(&pool)
        .await
        .expect("age media");
        media::replace_variants(
            &pool,
            &media_id,
            &[VariantRow {
                media_id: media_id.clone(),
                layer: "preview".to_owned(),
                max_edge: 1280,
                object_key: format!("media/{media_id}/preview/test"),
                content_type: "image/webp".to_owned(),
                digest: variant_digest.clone(),
                size: 8,
                width: Some(16),
                height: Some(16),
                expires_at: None,
                created_at: Utc::now(),
            }],
        )
        .await
        .expect("insert variant");

        let root = std::env::temp_dir().join(format!("nodus-runtime-media-{media_id}"));
        let variants = root.join("variants");
        tokio::fs::create_dir_all(&variants)
            .await
            .expect("media root");
        tokio::fs::write(root.join(&digest), b"original bytes")
            .await
            .expect("seed original");
        tokio::fs::write(variants.join(&variant_digest), b"preview")
            .await
            .expect("seed variant");

        let store = Store::from_pool(pool.clone());
        prune_media_in(&store, &root, &variants).await;

        assert!(
            media::by_id(&pool, &media_id)
                .await
                .expect("lookup")
                .is_none(),
            "an unreferenced upload past the grace window is deleted"
        );
        assert!(!tokio::fs::try_exists(root.join(&digest))
            .await
            .expect("original exists check"));
        assert!(!tokio::fs::try_exists(variants.join(&variant_digest))
            .await
            .expect("variant exists check"));
        let _ = tokio::fs::remove_dir_all(&root).await;
    }
}
