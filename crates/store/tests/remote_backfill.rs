//! What a lazy remote-profile backfill writes, and what it must never write.
//!
//! Every profile page reads these columns, so the rules are pinned here at the store: a
//! number the peer did not publish keeps what was stored instead of becoming `0`, a local
//! account is never written through the remote path, and a remote boost is stored once.

use nodus_server_core::Id;
use nodus_server_store::accounts::{self, NewAccount, RemoteAccount, RemoteBackfill};
use nodus_server_store::statuses::{self, NewRemoteStatus};
use nodus_server_store::Store;
use sqlx::PgPool;

const ACTOR: &str = "https://remote.test/users/alice";
const OUTBOX_PAGE_TWO: &str = "https://remote.test/users/alice/outbox?page=2";

async fn seed_remote(pool: &PgPool, uri: &str) -> String {
    let username = uri.rsplit('/').next().unwrap_or("remote");
    accounts::upsert_remote(
        pool,
        &RemoteAccount {
            uri,
            username,
            domain: "remote.test",
            display_name: "Remote",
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

async fn read_account(pool: &PgPool, id: &str) -> accounts::AccountRow {
    Store::from_pool(pool.clone())
        .account(id)
        .await
        .expect("read account")
        .expect("account exists")
}

async fn store_note(pool: &PgPool, account_id: &str, uri: &str) -> statuses::StatusRow {
    statuses::upsert_remote(
        pool,
        &NewRemoteStatus {
            id: &Id::new().to_string(),
            account_id,
            uri,
            content: "hi",
            content_html: "<p>hi</p>",
            spoiler_text: "",
            sensitive: false,
            visibility: "public",
            in_reply_to_id: None,
            in_reply_to_account_id: None,
            created_at: chrono::Utc::now(),
            language: None,
        },
    )
    .await
    .expect("store remote note")
}

#[sqlx::test(migrations = "./migrations")]
async fn a_backfill_stores_counts_rows_and_profile_columns(pool: PgPool) {
    let id = seed_remote(&pool, ACTOR).await;
    let fields = serde_json::json!([
        { "name": "FANBOX", "value": "https://example.test/fanbox", "verified_at": null }
    ]);
    let emojis = serde_json::json!([
        { "shortcode": "nsfw", "url": "https://remote.test/emoji/nsfw.png" }
    ]);
    let roles = serde_json::json!([
        {
            "name": "1年生",
            "color": null,
            "icon_url": null,
            "description": "Misskey.ioを使い始めて0年経過",
            "badge": true
        }
    ]);
    let row = accounts::save_remote_backfill(
        &pool,
        &id,
        &RemoteBackfill {
            followers_count: Some(12),
            following_count: Some(34),
            statuses_count: Some(1_006),
            fields: Some(&fields),
            display_name: Some("Café"),
            note: Some("<p>hi</p>"),
            avatar_url: Some("https://remote.test/alice.png"),
            header_url: None,
            locked: Some(true),
            bot: Some(false),
            emojis: Some(&emojis),
            roles: Some(&roles),
            language: Some("ja-JP"),
            location: Some("Tokyo"),
            birthday: Some("2000-01-01"),
            avatar_blurhash: Some("LEHV6nWB2yk8pyo0adR*.7kCMdnj"),
            banner_blurhash: Some("L6PZfSi_.AyE_3t7t7R**0o#DgR4"),
            ..RemoteBackfill::default()
        },
    )
    .await
    .expect("save backfill")
    .expect("the id names a remote account");

    assert_eq!(row.remote_followers_count, Some(12));
    assert_eq!(row.remote_following_count, Some(34));
    assert_eq!(row.remote_statuses_count, Some(1_006));
    assert_eq!(row.fields, fields);
    assert_eq!(row.emojis, emojis);
    assert_eq!(row.roles, roles);
    assert_eq!(row.language.as_deref(), Some("ja-JP"));
    assert_eq!(row.location.as_deref(), Some("Tokyo"));
    assert_eq!(row.birthday.as_deref(), Some("2000-01-01"));
    assert_eq!(
        row.avatar_blurhash.as_deref(),
        Some("LEHV6nWB2yk8pyo0adR*.7kCMdnj")
    );
    assert_eq!(
        row.banner_blurhash.as_deref(),
        Some("L6PZfSi_.AyE_3t7t7R**0o#DgR4")
    );
    assert_eq!(row.display_name, "Café");
    assert_eq!(row.note, "<p>hi</p>");
    assert_eq!(
        row.avatar_url.as_deref(),
        Some("https://remote.test/alice.png")
    );
    assert!(row.locked);
    assert!(
        row.remote_backfill_at.is_some(),
        "the timestamp is what keeps the next profile load from asking again"
    );
}

#[sqlx::test(migrations = "./migrations")]
async fn a_backfill_that_names_nothing_keeps_what_was_stored(pool: PgPool) {
    let id = seed_remote(&pool, ACTOR).await;
    let fields = serde_json::json!([
        { "name": "pixiv", "value": "https://example.test/px", "verified_at": null }
    ]);
    let roles = serde_json::json!([
        { "name": "Member", "color": null, "icon_url": null, "description": "", "badge": false }
    ]);
    accounts::save_remote_backfill(
        &pool,
        &id,
        &RemoteBackfill {
            followers_count: Some(12),
            fields: Some(&fields),
            roles: Some(&roles),
            language: Some("ja-JP"),
            location: Some("Tokyo"),
            birthday: Some("2000-01-01"),
            avatar_blurhash: Some("LEHV6nWB2yk8pyo0adR*.7kCMdnj"),
            banner_blurhash: Some("L6PZfSi_.AyE_3t7t7R**0o#DgR4"),
            display_name: Some("Café"),
            ..RemoteBackfill::default()
        },
    )
    .await
    .expect("first backfill");

    // A second read that saw only the status count — a peer whose follower collection
    // answered 403 — must not turn the stored counts and rows into zeroes and an empty list.
    let row = accounts::save_remote_backfill(
        &pool,
        &id,
        &RemoteBackfill {
            statuses_count: Some(5),
            ..RemoteBackfill::default()
        },
    )
    .await
    .expect("second backfill")
    .expect("remote account");

    assert_eq!(row.remote_followers_count, Some(12));
    assert_eq!(row.remote_following_count, None);
    assert_eq!(row.remote_statuses_count, Some(5));
    assert_eq!(row.fields, fields);
    assert_eq!(row.roles, roles, "an omitted role list keeps stored roles");
    assert_eq!(row.language.as_deref(), Some("ja-JP"));
    assert_eq!(row.location.as_deref(), Some("Tokyo"));
    assert_eq!(row.birthday.as_deref(), Some("2000-01-01"));
    assert_eq!(
        row.avatar_blurhash.as_deref(),
        Some("LEHV6nWB2yk8pyo0adR*.7kCMdnj")
    );
    assert_eq!(
        row.banner_blurhash.as_deref(),
        Some("L6PZfSi_.AyE_3t7t7R**0o#DgR4")
    );
    assert_eq!(row.display_name, "Café");
}

#[sqlx::test(migrations = "./migrations")]
async fn a_profile_update_replaces_details_and_leaves_them_alone_when_omitted(pool: PgPool) {
    let id = seed_remote(&pool, ACTOR).await;
    let row = accounts::update_remote_profile(
        &pool,
        ACTOR,
        &accounts::RemoteProfile {
            language: Some("ja-JP"),
            location: Some("Kyoto"),
            birthday: Some("2000-01-01"),
            avatar_blurhash: Some("LEHV6nWB2yk8pyo0adR*.7kCMdnj"),
            banner_blurhash: Some("L6PZfSi_.AyE_3t7t7R**0o#DgR4"),
            ..accounts::RemoteProfile::default()
        },
    )
    .await
    .expect("update profile")
    .expect("remote account");
    assert_eq!(row.id, id);
    assert_eq!(row.language.as_deref(), Some("ja-JP"));
    assert_eq!(row.location.as_deref(), Some("Kyoto"));
    assert_eq!(row.birthday.as_deref(), Some("2000-01-01"));
    assert_eq!(
        row.avatar_blurhash.as_deref(),
        Some("LEHV6nWB2yk8pyo0adR*.7kCMdnj")
    );
    assert_eq!(
        row.banner_blurhash.as_deref(),
        Some("L6PZfSi_.AyE_3t7t7R**0o#DgR4")
    );

    let kept = accounts::update_remote_profile(&pool, ACTOR, &accounts::RemoteProfile::default())
        .await
        .expect("update profile without details")
        .expect("remote account");
    assert_eq!(kept.language.as_deref(), Some("ja-JP"));
    assert_eq!(kept.location.as_deref(), Some("Kyoto"));
    assert_eq!(kept.birthday.as_deref(), Some("2000-01-01"));
    assert_eq!(
        kept.avatar_blurhash.as_deref(),
        Some("LEHV6nWB2yk8pyo0adR*.7kCMdnj")
    );
    assert_eq!(
        kept.banner_blurhash.as_deref(),
        Some("L6PZfSi_.AyE_3t7t7R**0o#DgR4")
    );
}

#[sqlx::test(migrations = "./migrations")]
async fn a_failed_profile_fetch_is_recorded_and_cleared_by_the_next_good_one(pool: PgPool) {
    let id = seed_remote(&pool, ACTOR).await;
    let row = accounts::mark_remote_backfill_failed(&pool, &id)
        .await
        .expect("record failure")
        .expect("remote account");
    assert!(row.remote_backfill_failed);
    assert!(
        row.remote_backfill_at.is_some(),
        "the attempt is timestamped so the retry is throttled"
    );

    let row = accounts::save_remote_backfill(
        &pool,
        &id,
        &RemoteBackfill {
            followers_count: Some(12),
            ..RemoteBackfill::default()
        },
    )
    .await
    .expect("save backfill")
    .expect("remote account");
    assert!(!row.remote_backfill_failed);
    assert_eq!(row.remote_followers_count, Some(12));
}

#[sqlx::test(migrations = "./migrations")]
async fn a_local_account_is_never_written_through_the_remote_path(pool: PgPool) {
    let id = seed_local(&pool, "alice").await;
    let saved = accounts::save_remote_backfill(
        &pool,
        &id,
        &RemoteBackfill {
            followers_count: Some(9),
            ..RemoteBackfill::default()
        },
    )
    .await
    .expect("save backfill");
    assert!(saved.is_none(), "the update is scoped to remote rows");
    let walked = accounts::save_remote_outbox(&pool, &id, Some(OUTBOX_PAGE_TWO), true)
        .await
        .expect("save outbox");
    assert!(walked.is_none(), "the outbox walk is scoped to remote rows");

    let failed = accounts::mark_remote_backfill_failed(&pool, &id)
        .await
        .expect("record failure");
    assert!(
        failed.is_none(),
        "the failure stamp is scoped to remote rows too"
    );

    let row = read_account(&pool, &id).await;
    assert_eq!(row.followers_count, 0);
    assert_eq!(row.remote_followers_count, None);
    assert!(!row.remote_backfill_failed);
    assert_eq!(row.remote_outbox_next, None);
    assert!(!row.remote_outbox_failed);
    assert_eq!(row.roles, serde_json::json!([]));
}

#[sqlx::test(migrations = "./migrations")]
async fn an_outbox_walk_stores_where_it_stopped(pool: PgPool) {
    let id = seed_remote(&pool, ACTOR).await;
    let row = accounts::save_remote_outbox(&pool, &id, Some(OUTBOX_PAGE_TWO), false)
        .await
        .expect("save outbox")
        .expect("remote account");
    assert_eq!(row.remote_outbox_next.as_deref(), Some(OUTBOX_PAGE_TWO));
    assert!(!row.remote_outbox_failed);
    assert!(row.remote_outbox_at.is_some());

    // A failed walk keeps the page it failed on, and says so, so a profile with no stored
    // posts reports the failure instead of an empty timeline.
    let row = accounts::save_remote_outbox(&pool, &id, Some(OUTBOX_PAGE_TWO), true)
        .await
        .expect("save failed walk")
        .expect("remote account");
    assert!(row.remote_outbox_failed);
    assert_eq!(row.remote_outbox_next.as_deref(), Some(OUTBOX_PAGE_TWO));

    let row = accounts::save_remote_outbox(&pool, &id, None, false)
        .await
        .expect("save exhausted walk")
        .expect("remote account");
    assert!(!row.remote_outbox_failed);
    assert_eq!(row.remote_outbox_next, None, "the outbox ended");
}

#[sqlx::test(migrations = "./migrations")]
async fn a_remote_boost_is_stored_once_and_is_not_local_content(pool: PgPool) {
    let author = seed_remote(&pool, "https://other.test/users/bob").await;
    let booster = seed_remote(&pool, ACTOR).await;
    let note = store_note(&pool, &author, "https://other.test/notes/1").await;
    let announced_at = 1_700_000_000_000_u64;
    let boost_id =
        Id::deterministic("announce:https://remote.test/users/bob/1", announced_at).to_string();
    let announce_uri = "https://remote.test/announces/1";

    let (row, created) = statuses::reblog_remote_status(
        &pool,
        &booster,
        &note.id,
        Some(&boost_id),
        Some(announce_uri),
    )
    .await
    .expect("boost the note")
    .expect("a public note can be boosted");
    assert!(created);
    assert!(!row.local, "the boost happened elsewhere");
    assert_eq!(row.reblog_of_id.as_deref(), Some(note.id.as_str()));
    assert_eq!(
        row.uri.as_deref(),
        Some(announce_uri),
        "the wrapper keeps the announcement's canonical uri"
    );
    assert_eq!(
        row.created_at.timestamp_millis(),
        i64::try_from(announced_at).expect("announced timestamp"),
        "a backfilled boost is dated to when it was announced"
    );
    assert_eq!(row.id, boost_id);

    // Walking the same outbox page again must not add a second boost row.
    let (again, created) = statuses::reblog_remote_status(&pool, &booster, &note.id, None, None)
        .await
        .expect("boost the note twice")
        .expect("still boostable");
    assert!(!created);
    assert_eq!(again.id, row.id);
    let boosts: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM status WHERE reblog_of_id = $1 AND account_id = $2",
    )
    .bind(&note.id)
    .bind(&booster)
    .fetch_one(&pool)
    .await
    .expect("count boosts");
    assert_eq!(boosts, 1);
}

#[sqlx::test(migrations = "./migrations")]
async fn an_inbound_boost_is_stored_once_under_the_derived_id(pool: PgPool) {
    let author = seed_remote(&pool, "https://other.test/users/bob").await;
    let booster = seed_remote(&pool, ACTOR).await;
    let note = store_note(&pool, &author, "https://other.test/notes/1").await;
    let boost_id = Id::deterministic(
        "announce:https://remote.test/announces/1",
        1_700_000_000_000,
    )
    .to_string();
    let announce_uri = "https://remote.test/announces/1";

    let row = statuses::reblog_with_id(&pool, &booster, &note.id, &boost_id, Some(announce_uri))
        .await
        .expect("boost the note")
        .expect("a public note can be boosted");
    assert_eq!(row.id, boost_id);
    assert_eq!(row.reblog_of_id.as_deref(), Some(note.id.as_str()));
    assert_eq!(row.uri.as_deref(), Some(announce_uri));

    let again = statuses::reblog_with_id(&pool, &booster, &note.id, &boost_id, None)
        .await
        .expect("boost the note twice")
        .expect("still boostable");
    assert_eq!(
        again.id, row.id,
        "a repeated boost does not add a second row"
    );
    assert_eq!(
        again.uri, row.uri,
        "a repeated delivery keeps the stored uri"
    );
    let boosts: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM status WHERE reblog_of_id = $1 AND account_id = $2",
    )
    .bind(&note.id)
    .bind(&booster)
    .fetch_one(&pool)
    .await
    .expect("count boosts");
    assert_eq!(boosts, 1);
}

#[sqlx::test(migrations = "./migrations")]
async fn a_boost_uri_that_collides_with_an_existing_status_is_not_reused(pool: PgPool) {
    let author = seed_remote(&pool, "https://other.test/users/bob").await;
    let booster = seed_remote(&pool, ACTOR).await;
    let note_uri = "https://other.test/notes/1";
    let note = store_note(&pool, &author, note_uri).await;
    let boost_id = Id::new().to_string();

    let (row, created) =
        statuses::reblog_remote_status(&pool, &booster, &note.id, Some(&boost_id), Some(note_uri))
            .await
            .expect("boost the note")
            .expect("a public note can be boosted");
    assert!(created);
    assert_eq!(
        row.uri, None,
        "the wrapped note's unique uri is not reused on the wrapper"
    );
}

#[sqlx::test(migrations = "./migrations")]
async fn a_profile_update_replaces_emojis_and_leaves_them_alone_when_omitted(pool: PgPool) {
    let id = seed_remote(&pool, ACTOR).await;
    let emojis = serde_json::json!([
        { "shortcode": "nsfw", "url": "https://remote.test/emoji/nsfw.png" }
    ]);
    let row = accounts::update_remote_profile(
        &pool,
        ACTOR,
        &accounts::RemoteProfile {
            emojis: Some(&emojis),
            ..accounts::RemoteProfile::default()
        },
    )
    .await
    .expect("update profile")
    .expect("remote account");
    assert_eq!(row.emojis, emojis);
    assert_eq!(row.id, id);

    let kept = accounts::update_remote_profile(&pool, ACTOR, &accounts::RemoteProfile::default())
        .await
        .expect("update profile without emojis")
        .expect("remote account");
    assert_eq!(kept.emojis, emojis, "an omitted emoji list is not cleared");

    let cleared_emojis = serde_json::json!([]);
    let cleared = accounts::update_remote_profile(
        &pool,
        ACTOR,
        &accounts::RemoteProfile {
            emojis: Some(&cleared_emojis),
            ..accounts::RemoteProfile::default()
        },
    )
    .await
    .expect("clear emojis")
    .expect("remote account");
    assert_eq!(cleared.emojis, cleared_emojis);
}

#[sqlx::test(migrations = "./migrations")]
async fn a_profile_update_replaces_roles_and_leaves_them_alone_when_omitted(pool: PgPool) {
    let id = seed_remote(&pool, ACTOR).await;
    let roles = serde_json::json!([
        {
            "name": "1年生",
            "color": "#ff0000",
            "icon_url": "https://remote.test/roles/first.png",
            "description": "first year",
            "badge": true
        }
    ]);
    let row = accounts::update_remote_profile(
        &pool,
        ACTOR,
        &accounts::RemoteProfile {
            roles: Some(&roles),
            ..accounts::RemoteProfile::default()
        },
    )
    .await
    .expect("update profile")
    .expect("remote account");
    assert_eq!(row.roles, roles);
    assert_eq!(row.id, id);

    let kept = accounts::update_remote_profile(&pool, ACTOR, &accounts::RemoteProfile::default())
        .await
        .expect("update profile without roles")
        .expect("remote account");
    assert_eq!(kept.roles, roles, "an omitted role list is not cleared");

    let replaced = serde_json::json!([
        {
            "name": "Member",
            "color": null,
            "icon_url": null,
            "description": "",
            "badge": false
        }
    ]);
    let set = accounts::set_roles(&pool, ACTOR, &replaced)
        .await
        .expect("set roles")
        .expect("remote account");
    assert_eq!(set.roles, replaced);

    let cleared_roles = serde_json::json!([]);
    let cleared = accounts::update_remote_profile(
        &pool,
        ACTOR,
        &accounts::RemoteProfile {
            roles: Some(&cleared_roles),
            ..accounts::RemoteProfile::default()
        },
    )
    .await
    .expect("clear roles")
    .expect("remote account");
    assert_eq!(cleared.roles, cleared_roles);
}

#[sqlx::test(migrations = "./migrations")]
async fn a_boost_announcement_without_published_does_not_land_in_1970(pool: PgPool) {
    let author = seed_remote(&pool, "https://other.test/users/bob").await;
    let booster = seed_remote(&pool, ACTOR).await;
    let note = store_note(&pool, &author, "https://other.test/notes/1").await;
    // Produced by `backfill::boost_id` when Announce carried no usable `published`.
    let boost_id = Id::deterministic("announce:https://remote.test/missing", 0).to_string();
    assert_eq!(
        boost_id
            .parse::<Id>()
            .expect("deterministic id")
            .timestamp_ms(),
        0,
        "the identity still sorts at the epoch"
    );
    let before = chrono::Utc::now() - chrono::Duration::seconds(1);
    let (row, created) = statuses::reblog_remote_status(
        &pool,
        &booster,
        &note.id,
        Some(&boost_id),
        Some("https://remote.test/announces/missing-published"),
    )
    .await
    .expect("boost the note")
    .expect("a public note can be boosted");
    assert!(created);
    assert_eq!(row.id, boost_id);
    assert!(
        row.created_at >= before
            && row.created_at <= chrono::Utc::now() + chrono::Duration::seconds(1),
        "an unusable id time falls back to insertion time, not 1970: {}",
        row.created_at
    );
    assert!(row.created_at.timestamp() > 1_000_000_000);

    // The deterministic id still makes a repeated Announce reuse the same row.
    let (again, created) =
        statuses::reblog_remote_status(&pool, &booster, &note.id, Some(&boost_id), None)
            .await
            .expect("boost the note twice")
            .expect("still boostable");
    assert!(!created);
    assert_eq!(again.id, row.id);
    let boosts: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM status WHERE reblog_of_id = $1 AND account_id = $2",
    )
    .bind(&note.id)
    .bind(&booster)
    .fetch_one(&pool)
    .await
    .expect("count boosts");
    assert_eq!(boosts, 1);
}

#[sqlx::test(migrations = "./migrations")]
async fn a_historical_remote_boost_does_not_fan_out_into_home_timelines(pool: PgPool) {
    let author = seed_remote(&pool, "https://other.test/users/bob").await;
    let booster = seed_remote(&pool, ACTOR).await;
    let follower = seed_local(&pool, "follower").await;
    nodus_server_store::social::follow(&pool, &follower, &booster, true, false)
        .await
        .expect("follower follows the remote booster");
    let note = store_note(&pool, &author, "https://other.test/notes/42").await;
    let boost_id = Id::deterministic("announce:https://remote.test/announces/42", 0).to_string();
    let (row, created) = statuses::reblog_remote_status(
        &pool,
        &booster,
        &note.id,
        Some(&boost_id),
        Some("https://remote.test/announces/42"),
    )
    .await
    .expect("boost the note")
    .expect("a public note can be boosted");
    assert!(created);
    let entries: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM timeline_entry WHERE status_id = $1 AND account_id = $2",
    )
    .bind(&row.id)
    .bind(&follower)
    .fetch_one(&pool)
    .await
    .expect("count timeline entries");
    assert_eq!(
        entries, 0,
        "a historical remote boost wrapper is graph/profile data, not a home timeline arrival"
    );
}

#[sqlx::test(migrations = "./migrations")]
async fn a_boost_edge_without_source_time_uses_the_boosted_status_time(pool: PgPool) {
    let author = seed_remote(&pool, "https://other.test/users/bob").await;
    let booster = seed_remote(&pool, ACTOR).await;
    let published = chrono::DateTime::parse_from_rfc3339("2024-06-01T12:00:00Z")
        .expect("timestamp")
        .with_timezone(&chrono::Utc);
    let note = statuses::upsert_remote(
        &pool,
        &NewRemoteStatus {
            id: &Id::new().to_string(),
            account_id: &author,
            uri: "https://other.test/notes/source-time",
            content: "hi",
            content_html: "<p>hi</p>",
            spoiler_text: "",
            sensitive: false,
            visibility: "public",
            in_reply_to_id: None,
            in_reply_to_account_id: None,
            created_at: published,
            language: None,
        },
    )
    .await
    .expect("store remote note");
    let inserted = nodus_server_store::boosts::record_edge(
        &pool,
        &note.id,
        &booster,
        None,
        Some("https://remote.test/announces/source-time"),
        false,
        None,
    )
    .await
    .expect("record boost edge");
    assert!(inserted);
    let edge_at: chrono::DateTime<chrono::Utc> = sqlx::query_scalar(
        "SELECT created_at FROM status_boost WHERE status_id = $1 AND account_id = $2",
    )
    .bind(&note.id)
    .bind(&booster)
    .fetch_one(&pool)
    .await
    .expect("read boost edge time");
    assert_eq!(
        edge_at, published,
        "missing source publication time uses source status time, not backfill wall-clock"
    );
}
