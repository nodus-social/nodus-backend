//! Merging a remote Misskey reaction map with this instance's stored reaction rows.
//!
//! The origin's map and `status_reaction` rows overlap when a local account reacts to a
//! remote post: the map already carries the origin's remote accounts, while the row is
//! ours. These tests pin the overlay rule and the caveats around a re-read.

use chrono::Utc;
use nodus_server_core::Id;
use nodus_server_store::accounts::{self, NewAccount, RemoteAccount};
use nodus_server_store::remote_counts::{self, RemoteStatusCounts};
use nodus_server_store::statuses::{self, NewRemoteStatus, NewStatus, ReactionCount};
use sqlx::PgPool;

async fn seed_local(pool: &PgPool, username: &str) -> String {
    accounts::insert(
        pool,
        &NewAccount {
            username,
            display_name: username,
            note: "",
            bot: false,
            locked: false,
        },
    )
    .await
    .expect("seed local account")
    .id
}

async fn seed_remote(pool: &PgPool) -> String {
    accounts::upsert_remote(
        pool,
        &RemoteAccount {
            uri: "https://remote.test/users/alice",
            username: "alice",
            domain: "remote.test",
            display_name: "Alice",
            note: "",
            avatar_url: None,
            header_url: None,
            inbox_url: None,
            shared_inbox_url: None,
            public_key_pem: None,
            locked: false,
            bot: false,
        },
    )
    .await
    .expect("seed remote actor")
    .id
}

async fn remote_note(pool: &PgPool, account_id: &str) -> String {
    remote_note_uri(pool, account_id, "https://remote.test/notes/abc").await
}

async fn remote_note_uri(pool: &PgPool, account_id: &str, uri: &str) -> String {
    let id = Id::new().to_string();
    statuses::upsert_remote(
        pool,
        &NewRemoteStatus {
            id: &id,
            account_id,
            uri,
            content: "hi",
            content_html: "<p>hi</p>",
            spoiler_text: "",
            sensitive: false,
            visibility: "public",
            in_reply_to_id: None,
            in_reply_to_account_id: None,
            created_at: Utc::now(),
            language: None,
        },
    )
    .await
    .expect("store remote note")
    .id
}

async fn local_note(pool: &PgPool, account_id: &str) -> String {
    let id = Id::new().to_string();
    statuses::create(
        pool,
        &NewStatus {
            id: &id,
            account_id,
            content: "hello",
            content_html: "<p>hello</p>",
            content_source: None,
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
    .expect("store local note");
    id
}

fn counts(reactions: &[(&str, i64)]) -> RemoteStatusCounts {
    RemoteStatusCounts {
        favourites_count: Some(reactions.iter().map(|(_, count)| *count).sum()),
        reblogs_count: None,
        replies_count: None,
        reactions: Some(
            reactions
                .iter()
                .map(|(reaction, count)| ((*reaction).to_owned(), *count))
                .collect(),
        ),
        reaction_emojis: None,
    }
}

#[sqlx::test(migrations = "./migrations")]
async fn a_local_reaction_overlays_the_remote_map_and_counts_add(pool: PgPool) {
    let author = seed_remote(&pool).await;
    let reader = seed_local(&pool, "reader").await;
    let status = remote_note(&pool, &author).await;
    let saved = remote_counts::save(&pool, &status, &counts(&[("❤", 4), (":blob_uooo@.:", 18)]))
        .await
        .expect("save remote reactions")
        .expect("remote status");
    assert_eq!(saved.remote_reactions.0.get("❤"), Some(&4));
    assert_eq!(saved.remote_reactions.0.get(":blob_uooo@.:"), Some(&18));

    statuses::set_reaction(&pool, &status, &reader, "❤")
        .await
        .expect("local reaction");

    assert_eq!(
        statuses::reactions(&pool, &status)
            .await
            .expect("merged reactions"),
        vec![
            ReactionCount {
                reaction: ":blob_uooo@remote.test:".to_owned(),
                count: 18,
            },
            ReactionCount {
                reaction: "❤".to_owned(),
                count: 5,
            },
        ],
        "the remote map is kept and the local account's row adds one"
    );
}

#[sqlx::test(migrations = "./migrations")]
async fn a_remote_row_does_not_double_count_a_glyph_the_origin_map_has(pool: PgPool) {
    let author = seed_remote(&pool).await;
    let reader = seed_local(&pool, "reader").await;
    let status = remote_note(&pool, &author).await;
    remote_counts::save(&pool, &status, &counts(&[("❤", 4)]))
        .await
        .expect("save remote reactions");

    // A remote actor's inbound reaction on the same glyph is already part of the origin's
    // map, so only the local account's row adds; a new glyph the map has never seen still
    // lands in the local tally.
    statuses::set_reaction(&pool, &status, &author, "❤")
        .await
        .expect("remote same glyph");
    assert_eq!(
        statuses::reactions(&pool, &status)
            .await
            .expect("merged reactions"),
        vec![ReactionCount {
            reaction: "❤".to_owned(),
            count: 4,
        }],
        "the origin's count already includes remote accounts"
    );

    statuses::set_reaction(&pool, &status, &reader, "🔥")
        .await
        .expect("local new glyph");
    statuses::set_reaction(&pool, &status, &author, "🔥")
        .await
        .expect("remote new glyph");
    let merged = statuses::reactions(&pool, &status)
        .await
        .expect("merged reactions");
    assert_eq!(
        merged,
        vec![
            ReactionCount {
                reaction: "❤".to_owned(),
                count: 4,
            },
            ReactionCount {
                reaction: "🔥".to_owned(),
                count: 2,
            },
        ]
    );
}

#[sqlx::test(migrations = "./migrations")]
async fn a_local_post_with_no_remote_map_counts_every_stored_row(pool: PgPool) {
    let author = seed_local(&pool, "author").await;
    let remote = seed_remote(&pool).await;
    let status = local_note(&pool, &author).await;
    statuses::set_reaction(&pool, &status, &author, "👍")
        .await
        .expect("author reaction");
    statuses::set_reaction(&pool, &status, &remote, "👍")
        .await
        .expect("inbound remote reaction");

    assert_eq!(
        statuses::reactions(&pool, &status)
            .await
            .expect("merged reactions"),
        vec![ReactionCount {
            reaction: "👍".to_owned(),
            count: 2,
        }],
        "a local post has no origin map, so both rows count"
    );
}

#[sqlx::test(migrations = "./migrations")]
async fn inline_counts_do_not_erase_a_stored_remote_reaction_map(pool: PgPool) {
    let author = seed_remote(&pool).await;
    let status = remote_note(&pool, &author).await;
    remote_counts::save(&pool, &status, &counts(&[("❤", 4)]))
        .await
        .expect("save remote reactions");
    remote_counts::record_inline(
        &pool,
        &status,
        &RemoteStatusCounts {
            replies_count: Some(2),
            ..RemoteStatusCounts::default()
        },
    )
    .await
    .expect("inline counts");
    let row = statuses::by_id(&pool, &status)
        .await
        .expect("read status")
        .expect("status exists");
    assert_eq!(row.remote_replies_count, Some(2));
    assert_eq!(
        row.remote_reactions.0.get("❤"),
        Some(&4),
        "a note document without a map leaves the stored map alone"
    );
}

#[sqlx::test(migrations = "./migrations")]
async fn viewer_reaction_reads_are_keyed_by_status_and_account(pool: PgPool) {
    let author = seed_local(&pool, "author").await;
    let viewer = seed_local(&pool, "viewer").await;
    let other = seed_local(&pool, "other").await;
    let first = local_note(&pool, &author).await;
    let second = local_note(&pool, &author).await;
    let silent = local_note(&pool, &author).await;
    statuses::set_reaction(&pool, &first, &viewer, ":blob@remote.example:")
        .await
        .expect("viewer reaction on first");
    statuses::set_reaction(&pool, &second, &viewer, "🔥")
        .await
        .expect("viewer reaction on second");
    statuses::set_reaction(&pool, &first, &other, "⭐")
        .await
        .expect("other reaction on first");

    assert_eq!(
        statuses::reaction_of(&pool, &first, &viewer)
            .await
            .expect("single reaction"),
        Some(":blob@remote.example:".to_owned()),
        "the stored canonical key comes back unchanged"
    );
    assert_eq!(
        statuses::reaction_of(&pool, &silent, &viewer)
            .await
            .expect("missing reaction"),
        None
    );

    let ids = vec![first.clone(), second.clone(), silent];
    let reactions = statuses::viewer_reactions(&pool, &viewer, &ids)
        .await
        .expect("batch viewer reactions");
    assert_eq!(
        reactions.get(&first).map(String::as_str),
        Some(":blob@remote.example:")
    );
    assert_eq!(reactions.get(&second).map(String::as_str), Some("🔥"));
    assert_eq!(
        reactions.len(),
        2,
        "unreacted statuses are absent, not padded"
    );
}

#[sqlx::test(migrations = "./migrations")]
async fn legacy_misskey_reaction_keys_are_normalized_by_migration_and_read(pool: PgPool) {
    let author = seed_remote(&pool).await;
    let status = remote_note(&pool, &author).await;
    remote_counts::save(
        &pool,
        &status,
        &RemoteStatusCounts {
            favourites_count: Some(20),
            reblogs_count: None,
            replies_count: None,
            reactions: Some(
                [
                    (":blob_uooo@.:".to_owned(), 18_i64),
                    (":blob_uooo@remote.test:".to_owned(), 2_i64),
                    ("❤".to_owned(), 4_i64),
                ]
                .into_iter()
                .collect(),
            ),
            reaction_emojis: Some(
                [
                    (
                        "blob_uooo@.".to_owned(),
                        "https://social.test/media/blob-uooo".to_owned(),
                    ),
                    (
                        "bare_emoji".to_owned(),
                        "https://social.test/media/bare-emoji".to_owned(),
                    ),
                ]
                .into_iter()
                .collect(),
            ),
        },
    )
    .await
    .expect("seed legacy counts");

    let before_emojis: Option<serde_json::Value> =
        sqlx::query_scalar("SELECT remote_reaction_emojis FROM status WHERE id = $1")
            .bind(&status)
            .fetch_one(&pool)
            .await
            .expect("read legacy emoji map");
    assert!(before_emojis
        .as_ref()
        .and_then(|value| value.get("blob_uooo@."))
        .is_some());

    sqlx::raw_sql(include_str!(
        "../migrations/0108_normalize_misskey_reaction_keys.sql"
    ))
    .execute(&pool)
    .await
    .expect("run normalization migration");

    let row = statuses::by_id(&pool, &status)
        .await
        .expect("read migrated status")
        .expect("status exists");
    assert_eq!(
        row.remote_reactions.0.get(":blob_uooo@remote.test:"),
        Some(&20),
        "legacy @. and canonical keys collapse with summed counts: {:?}",
        row.remote_reactions.0
    );
    assert!(!row.remote_reactions.0.contains_key(":blob_uooo@.:"));
    let after_emojis: Option<serde_json::Value> =
        sqlx::query_scalar("SELECT remote_reaction_emojis FROM status WHERE id = $1")
            .bind(&status)
            .fetch_one(&pool)
            .await
            .expect("read migrated emoji map");
    let after_emojis = after_emojis.expect("emoji map");
    assert_eq!(
        after_emojis
            .get("blob_uooo@remote.test")
            .and_then(serde_json::Value::as_str),
        Some("https://social.test/media/blob-uooo")
    );
    assert!(after_emojis.get("blob_uooo@.").is_none());

    assert_eq!(
        statuses::reactions(&pool, &status)
            .await
            .expect("read canonical reactions"),
        vec![
            ReactionCount {
                reaction: ":blob_uooo@remote.test:".to_owned(),
                count: 20,
            },
            ReactionCount {
                reaction: "❤".to_owned(),
                count: 4,
            },
        ]
    );
    let emojis = statuses::reaction_emojis_of(&pool, &status)
        .await
        .expect("read canonical reaction emojis");
    assert_eq!(
        emojis
            .iter()
            .map(|emoji| emoji.shortcode.as_str())
            .collect::<Vec<_>>(),
        vec!["bare_emoji@remote.test", "blob_uooo@remote.test"]
    );
}

#[sqlx::test(migrations = "./migrations")]
async fn repair_migration_clears_freshness_for_legacy_and_incomplete_reaction_maps(pool: PgPool) {
    let author = seed_remote(&pool).await;
    let legacy = remote_note_uri(&pool, &author, "https://remote.test/notes/legacy").await;
    let missing_emoji =
        remote_note_uri(&pool, &author, "https://remote.test/notes/missing-emoji").await;
    let complete = remote_note_uri(&pool, &author, "https://remote.test/notes/complete").await;
    let unicode_only = remote_note_uri(&pool, &author, "https://remote.test/notes/unicode").await;

    let save = |status: String, reactions: &[(&str, i64)], emojis: Option<&[(&str, &str)]>| {
        let pool = pool.clone();
        let reactions = reactions
            .iter()
            .map(|(key, count)| ((*key).to_owned(), *count))
            .collect();
        let reaction_emojis = emojis.map(|entries| {
            entries
                .iter()
                .map(|(key, url)| ((*key).to_owned(), (*url).to_owned()))
                .collect()
        });
        async move {
            let saved = remote_counts::save(
                &pool,
                &status,
                &RemoteStatusCounts {
                    favourites_count: Some(20),
                    reblogs_count: None,
                    replies_count: None,
                    reactions: Some(reactions),
                    reaction_emojis,
                },
            )
            .await
            .expect("save counts")
            .expect("remote status");
            assert!(saved.remote_counts_at.is_some());
        }
    };
    save(legacy.clone(), &[(":blob@.:", 3)], None).await;
    save(missing_emoji.clone(), &[(":blob@remote.test:", 3)], None).await;
    save(
        complete.clone(),
        &[(":blob@remote.test:", 3)],
        Some(&[("blob@remote.test", "https://social.test/media/blob")]),
    )
    .await;
    save(unicode_only.clone(), &[("❤", 3)], None).await;

    sqlx::raw_sql(include_str!(
        "../migrations/0110_repair_legacy_reaction_maps.sql"
    ))
    .execute(&pool)
    .await
    .expect("run reaction map repair migration");

    for (status, label) in [
        (&legacy, "legacy @. reaction"),
        (&missing_emoji, "missing reaction emoji token"),
    ] {
        let row = statuses::by_id(&pool, status)
            .await
            .expect("read status")
            .expect("status exists");
        assert!(
            row.remote_counts_at.is_none(),
            "{label} must be refreshed on the next read"
        );
        assert!(!row.remote_counts_failed);
    }
    for (status, label) in [
        (&complete, "complete emoji map"),
        (&unicode_only, "unicode only"),
    ] {
        let row = statuses::by_id(&pool, status)
            .await
            .expect("read status")
            .expect("status exists");
        assert!(
            row.remote_counts_at.is_some(),
            "{label} must not be cleared"
        );
    }
}
