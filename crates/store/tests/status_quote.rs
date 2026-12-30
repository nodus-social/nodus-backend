//! Stored quote relations against a migrated schema.
//!
//! A relation must survive an unresolved target, resolve it by URI once the target arrives,
//! and hide a tombstoned target without deleting the quoting post.

use chrono::Utc;
use sqlx::PgPool;

use nodus_server_core::Id;
use nodus_server_store::accounts::{self, RemoteAccount};
use nodus_server_store::quotes::{self, QuoteLink};
use nodus_server_store::statuses::{self, NewRemoteStatus};

const ACTOR: &str = "https://remote.test/users/alice";
const SOURCE_URI: &str = "https://remote.test/notes/source";
const TARGET_URI: &str = "https://remote.test/notes/target";

async fn seed_remote(pool: &PgPool, uri: &str, username: &str) -> String {
    accounts::upsert_remote(
        pool,
        &RemoteAccount {
            uri,
            username,
            domain: "remote.test",
            display_name: username,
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

async fn store_note(pool: &PgPool, account_id: &str, uri: &str) -> statuses::StatusRow {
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
}

#[sqlx::test(migrations = "./migrations")]
async fn a_saved_quote_resolves_by_id_and_by_uri(pool: PgPool) {
    let author = seed_remote(&pool, ACTOR, "alice").await;
    let source = store_note(&pool, &author, SOURCE_URI).await;
    let target = store_note(&pool, &author, TARGET_URI).await;

    quotes::save(&pool, &source.id, Some(&target.id), TARGET_URI)
        .await
        .expect("save resolved quote");

    let link = quotes::link(&pool, &source.id)
        .await
        .expect("read link")
        .expect("quote link");
    assert_eq!(
        link,
        QuoteLink {
            status_id: source.id.clone(),
            quoted_uri: TARGET_URI.to_owned(),
            target_id: Some(target.id.clone()),
        }
    );
    assert_eq!(
        quotes::target_id(&pool, &source.id)
            .await
            .expect("target id"),
        Some(target.id.clone())
    );
    let raw = quotes::by_status(&pool, &source.id)
        .await
        .expect("raw quote")
        .expect("quote row");
    assert_eq!(raw.quoted_status_id.as_deref(), Some(target.id.as_str()));
    assert_eq!(raw.quoted_uri, TARGET_URI);

    let later_uri = "https://remote.test/notes/later";
    quotes::save(&pool, &source.id, None, later_uri)
        .await
        .expect("save unresolved quote");
    let unresolved = quotes::link(&pool, &source.id)
        .await
        .expect("read unresolved")
        .expect("quote row");
    assert_eq!(unresolved.target_id, None);
    assert_eq!(unresolved.quoted_uri, later_uri);

    let later = store_note(&pool, &author, later_uri).await;
    assert_eq!(
        quotes::target_id(&pool, &source.id)
            .await
            .expect("resolve by uri"),
        Some(later.id.clone()),
        "a target arriving later resolves the stored URI"
    );
    let batch = quotes::target_ids(&pool, &[source.id.clone(), later.id.clone()])
        .await
        .expect("batch target ids");
    assert_eq!(batch.get(&source.id), Some(&later.id));
    assert!(!batch.contains_key(&later.id));

    assert!(statuses::delete_remote(&pool, later_uri, &author)
        .await
        .expect("tombstone target"));
    assert_eq!(
        quotes::target_id(&pool, &source.id)
            .await
            .expect("tombstoned target"),
        None,
        "a deleted quoted status must be omitted"
    );

    quotes::remove(&pool, &source.id)
        .await
        .expect("remove quote");
    assert!(quotes::link(&pool, &source.id)
        .await
        .expect("read removed")
        .is_none());
}

#[sqlx::test(migrations = "./migrations")]
async fn a_self_quote_never_creates_a_self_loop(pool: PgPool) {
    let author = seed_remote(&pool, ACTOR, "alice").await;
    let source = store_note(&pool, &author, SOURCE_URI).await;

    quotes::save(
        &pool,
        &source.id,
        Some(&source.id),
        "https://remote.test/notes/other",
    )
    .await
    .expect("save self quote");
    let raw = quotes::by_status(&pool, &source.id)
        .await
        .expect("raw quote")
        .expect("quote row");
    assert_eq!(raw.quoted_status_id, None);
    assert_eq!(
        quotes::target_id(&pool, &source.id)
            .await
            .expect("target id"),
        None
    );
}
