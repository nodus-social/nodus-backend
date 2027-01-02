//! The outbox repair path that refreshes an already stored note in place.

use std::time::Duration;

use chrono::{DateTime, Utc};
use serde_json::{json, Value};
use sqlx::PgPool;

use nodus_server_store::accounts::{self, AccountRow, RemoteAccount, RemoteBackfill};
use nodus_server_store::backfill_orders;
use nodus_server_store::media;
use nodus_server_store::quotes;
use nodus_server_store::statuses::{self, NewRemoteStatus, ProfileSort, StatusEmoji};
use nodus_server_store::Store;

use super::super::Budget;
use super::ingest::{store_note, Fetches};
use crate::backfill::misskey::test_hook::{
    install as install_notes, requests as notes_requests, ScriptedNotes,
};
use crate::backfill::thread::misskey_test_hook::install as install_emoji;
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

fn unique_tag() -> String {
    nodus_server_core::Id::new().to_string().to_lowercase()
}

async fn seed_history_account(pool: &PgPool, tag: &str, reported: i64) -> (AccountRow, String) {
    let user_id = format!("uid{tag}");
    let uri = format!("https://misskey.test/users/{user_id}");
    let row = accounts::upsert_remote(
        pool,
        &RemoteAccount {
            uri: &uri,
            username: &format!("user{tag}"),
            domain: "misskey.test",
            display_name: "Misskey History",
            note: "",
            avatar_url: None,
            header_url: None,
            inbox_url: Some(&format!("{uri}/inbox")),
            shared_inbox_url: None,
            public_key_pem: None,
            locked: false,
            bot: false,
        },
    )
    .await
    .expect("seed remote history account");
    let account = accounts::save_remote_backfill(
        pool,
        &row.id,
        &RemoteBackfill {
            statuses_count: Some(reported),
            ..RemoteBackfill::default()
        },
    )
    .await
    .expect("save remote backfill")
    .expect("remote account");
    (account, user_id)
}

fn rfc3339(raw: &str) -> DateTime<Utc> {
    DateTime::parse_from_rfc3339(raw)
        .expect("valid rfc3339")
        .with_timezone(&Utc)
}

async fn seed_stored_status(
    pool: &PgPool,
    account_id: &str,
    uri: &str,
    published: &str,
    content: &str,
) -> statuses::StatusRow {
    let id = crate::backfill::published_id(uri, Some(published));
    statuses::upsert_remote(
        pool,
        &NewRemoteStatus {
            id: &id,
            account_id,
            uri,
            content,
            content_html: &format!("<p>{content}</p>"),
            spoiler_text: "",
            sensitive: false,
            visibility: "public",
            in_reply_to_id: None,
            in_reply_to_account_id: None,
            created_at: rfc3339(published),
            language: None,
        },
    )
    .await
    .expect("seed stored status")
}

fn misskey_note(_origin: &str, user_id: &str, id: &str, published: &str, text: &str) -> Value {
    json!({
        "id": id,
        "createdAt": published,
        "content": format!("<p>{text}</p>"),
        "visibility": "public",
        "user": {
            "id": user_id,
            "username": "user",
            "host": null
        }
    })
}

fn outbox_page(url: &str, items: Vec<Value>) -> Value {
    json!({
        "id": url,
        "type": "OrderedCollectionPage",
        "orderedItems": items
    })
}

fn misskey_cursor(id: &str) -> String {
    format!("{}{id}", super::MISSKEY_CURSOR_PREFIX)
}

#[sqlx::test(migrations = "../store/migrations")]
async fn background_misskey_fallback_continues_past_one_ap_status_and_pages_older(pool: PgPool) {
    let state = test_state(pool.clone());
    let tag = unique_tag();
    let origin = "https://misskey.test";
    let (account, user_id) = seed_history_account(&pool, &tag, 40).await;
    let actor_uri = account.uri.clone().expect("actor uri");

    let anchor_id = format!("anchor{tag}");
    let anchor_uri = format!("{origin}/notes/{anchor_id}");
    seed_stored_status(
        &pool,
        &account.id,
        &anchor_uri,
        "2025-01-01T00:00:00Z",
        "anchor",
    )
    .await;

    let newer_id = format!("newer{tag}");
    let newer_uri = format!("{origin}/notes/{newer_id}");
    let outbox_url = format!("{actor_uri}/outbox");
    crate::backfill::test_hook::install_json(
        &outbox_url,
        outbox_page(
            &outbox_url,
            vec![json!({
                "type": "Note",
                "id": newer_uri,
                "attributedTo": actor_uri,
                "published": "2026-01-02T00:00:00Z",
                "content": "<p>newer via outbox</p>",
                "to": ["https://www.w3.org/ns/activitystreams#Public"]
            })],
        ),
    );

    let older1 = format!("older1{tag}");
    let older2 = format!("older2{tag}");
    let older3 = format!("older3{tag}");
    let older4 = format!("older4{tag}");
    install_notes(
        origin,
        &user_id,
        None,
        ScriptedNotes::Page(vec![
            misskey_note(
                origin,
                &user_id,
                &older1,
                "2024-12-02T00:00:00Z",
                "older one",
            ),
            misskey_note(
                origin,
                &user_id,
                &older2,
                "2024-12-01T00:00:00Z",
                "older two",
            ),
        ]),
    );
    install_notes(
        origin,
        &user_id,
        Some(&older2),
        ScriptedNotes::Page(vec![
            misskey_note(
                origin,
                &user_id,
                &older3,
                "2024-11-02T00:00:00Z",
                "older three",
            ),
            misskey_note(
                origin,
                &user_id,
                &older4,
                "2024-11-01T00:00:00Z",
                "older four",
            ),
        ]),
    );
    install_notes(
        origin,
        &user_id,
        Some(&older4),
        ScriptedNotes::Page(Vec::new()),
    );

    let account = state
        .store()
        .account(&account.id)
        .await
        .expect("read account")
        .expect("account row");
    assert_eq!(
        account.statuses_count, 1,
        "the anchor is the only stored row"
    );

    let budget = Budget::start(Duration::from_secs(5));
    let outcome = super::walk_within_policy(
        &state,
        &account,
        20,
        &budget,
        super::WalkPolicy::background(),
    )
    .await
    .expect("first background walk");
    assert!(!outcome.failed);
    assert!(!outcome.truncated);
    assert_eq!(
        notes_requests(origin, &user_id),
        vec![None],
        "the fallback starts from the newest Misskey history page"
    );
    assert_eq!(
        outcome.account.remote_outbox_next.as_deref(),
        Some(misskey_cursor(&older2).as_str()),
        "the first page leaves a resumable marker for older history"
    );
    assert_eq!(
        outcome.account.statuses_count, 4,
        "AP page + Misskey page stored"
    );
    assert!(
        !crate::backfill::profile_backfill_pending(&outcome.account),
        "a remaining history cursor is loaded on demand, not reported as automatic pending work"
    );
    assert!(
        !crate::backfill::order_backfill_pending(&state, &outcome.account, ProfileSort::Newest)
            .await,
        "clients must not auto-poll speculative history"
    );

    // Explicitly marking an order pending still writes the saved cursor to it.
    backfill_orders::mark_complete(&pool, &account.id, backfill_orders::ORDER_NEWEST)
        .await
        .expect("mark order complete");
    crate::backfill::record_order_state(&state, &outcome.account, ProfileSort::Newest, true).await;
    let order = backfill_orders::get(&pool, &account.id, backfill_orders::ORDER_NEWEST)
        .await
        .expect("read order")
        .expect("order row");
    assert_eq!(order.state, "pending");
    assert_eq!(
        order.cursor.as_deref(),
        Some(misskey_cursor(&older2).as_str())
    );

    let budget = Budget::start(Duration::from_secs(5));
    let outcome = super::walk_within_policy(
        &state,
        &outcome.account,
        20,
        &budget,
        super::WalkPolicy::background(),
    )
    .await
    .expect("second background walk");
    assert_eq!(
        notes_requests(origin, &user_id),
        vec![None, Some(older2.clone())],
        "the saved marker resumes the next Misskey page"
    );
    assert_eq!(
        outcome.account.remote_outbox_next.as_deref(),
        Some(misskey_cursor(&older4).as_str())
    );
    assert_eq!(outcome.account.statuses_count, 6);
    assert!(statuses::by_uri(&pool, &format!("{origin}/notes/{older3}"))
        .await
        .expect("look up older three")
        .is_some());

    let budget = Budget::start(Duration::from_secs(5));
    let outcome = super::walk_within_policy(
        &state,
        &outcome.account,
        20,
        &budget,
        super::WalkPolicy::background(),
    )
    .await
    .expect("final background walk");
    assert_eq!(outcome.account.statuses_count, 6);
    assert_eq!(
        outcome.account.remote_outbox_next, None,
        "only an empty Misskey page marks the history exhausted"
    );
    assert!(!crate::backfill::profile_backfill_pending(&outcome.account));
}

#[sqlx::test(migrations = "../store/migrations")]
async fn ap_outbox_budget_refusal_still_runs_misskey_history_and_keeps_its_cursor(pool: PgPool) {
    let tag = unique_tag();
    let origin = "https://misskey.test";
    let (account, user_id) = seed_history_account(&pool, &tag, 40).await;
    let anchor_id = format!("anchor{tag}");
    let anchor_uri = format!("{origin}/notes/{anchor_id}");
    seed_stored_status(
        &pool,
        &account.id,
        &anchor_uri,
        "2025-01-01T00:00:00Z",
        "anchor",
    )
    .await;

    let older1 = format!("older1{tag}");
    let older2 = format!("older2{tag}");
    install_notes(
        origin,
        &user_id,
        None,
        ScriptedNotes::Page(vec![
            misskey_note(
                origin,
                &user_id,
                &older1,
                "2024-12-02T00:00:00Z",
                "older one",
            ),
            misskey_note(
                origin,
                &user_id,
                &older2,
                "2024-12-01T00:00:00Z",
                "older two",
            ),
        ]),
    );

    let state =
        test_state(pool.clone()).with_remote_budget(crate::remote_budget::RemoteBudgetConfig {
            concurrency: 1,
            acquire_timeout: Duration::from_millis(10),
            ..crate::remote_budget::RemoteBudgetConfig::default()
        });
    let account = state
        .store()
        .account(&account.id)
        .await
        .expect("read account")
        .expect("account row");
    let held = state
        .remote_budget()
        .acquire("misskey.test")
        .await
        .expect("hold the only outbound slot");

    let budget = Budget::start(Duration::from_secs(5));
    let outcome = super::walk_within_policy(
        &state,
        &account,
        20,
        &budget,
        super::WalkPolicy::background(),
    )
    .await
    .expect("refused AP outbox walk");
    drop(held);
    assert!(!outcome.failed);
    assert!(!outcome.truncated);
    assert_eq!(
        notes_requests(origin, &user_id),
        vec![None],
        "Misskey history ran even though the AP outbox read was refused locally"
    );
    assert_eq!(outcome.account.statuses_count, 3);
    assert_eq!(
        outcome.account.remote_outbox_next.as_deref(),
        Some(misskey_cursor(&older2).as_str())
    );

    let zero = Budget::start(Duration::ZERO);
    let stalled = super::walk_within_policy(
        &state,
        &outcome.account,
        20,
        &zero,
        super::WalkPolicy::background(),
    )
    .await
    .expect("budget-exhausted walk");
    assert!(stalled.truncated);
    assert_eq!(
        stalled.account.remote_outbox_next.as_deref(),
        Some(misskey_cursor(&older2).as_str()),
        "a truncated Misskey resume marker is never dropped"
    );
}

#[sqlx::test(migrations = "../store/migrations")]
async fn explicit_misskey_walk_reads_consecutive_pages_until_the_page_is_filled_or_exhausted(
    pool: PgPool,
) {
    let state = test_state(pool.clone());
    let tag = unique_tag();
    let origin = "https://misskey.test";
    let (account, user_id) = seed_history_account(&pool, &tag, 20).await;
    let actor_uri = account.uri.clone().expect("actor uri");
    let anchor_id = format!("anchor{tag}");
    seed_stored_status(
        &pool,
        &account.id,
        &format!("{origin}/notes/{anchor_id}"),
        "2025-01-01T00:00:00Z",
        "anchor",
    )
    .await;
    let outbox_url = format!("{actor_uri}/outbox");
    crate::backfill::test_hook::install_json(&outbox_url, outbox_page(&outbox_url, Vec::new()));

    let page1 = format!("p1{tag}");
    let page2 = format!("p2{tag}");
    let page3 = format!("p3{tag}");
    let page4 = format!("p4{tag}");
    install_notes(
        origin,
        &user_id,
        None,
        ScriptedNotes::Page(vec![
            misskey_note(origin, &user_id, &page1, "2024-10-02T00:00:00Z", "one"),
            misskey_note(origin, &user_id, &page2, "2024-10-01T00:00:00Z", "two"),
        ]),
    );
    install_notes(
        origin,
        &user_id,
        Some(&page2),
        ScriptedNotes::Page(vec![
            misskey_note(origin, &user_id, &page3, "2024-09-02T00:00:00Z", "three"),
            misskey_note(origin, &user_id, &page4, "2024-09-01T00:00:00Z", "four"),
        ]),
    );
    install_notes(
        origin,
        &user_id,
        Some(&page4),
        ScriptedNotes::Page(Vec::new()),
    );

    let account = state
        .store()
        .account(&account.id)
        .await
        .expect("read account")
        .expect("account row");
    let budget = Budget::start(Duration::from_secs(5));
    let outcome =
        super::walk_within_policy(&state, &account, 5, &budget, super::WalkPolicy::explicit())
            .await
            .expect("explicit walk");
    assert!(!outcome.failed);
    assert!(!outcome.truncated);
    assert_eq!(
        notes_requests(origin, &user_id),
        vec![None, Some(page2), Some(page4)],
        "explicit paging keeps reading older pages while the request is short"
    );
    assert_eq!(
        outcome.account.remote_outbox_next, None,
        "the exhausting empty page clears the cursor"
    );
    assert_eq!(outcome.account.statuses_count, 5);
}

#[sqlx::test(migrations = "../store/migrations")]
async fn misskey_renote_pages_resolve_embedded_emojis_and_continue_older(pool: PgPool) {
    let state = test_state(pool.clone());
    let tag = unique_tag();
    let origin = "https://misskey.test";
    let (account, user_id) = seed_history_account(&pool, &tag, 20).await;
    let actor_uri = account.uri.clone().expect("actor uri");
    let outbox_url = format!("{actor_uri}/outbox");
    crate::backfill::test_hook::install_json(&outbox_url, outbox_page(&outbox_url, Vec::new()));

    let target_id = format!("target{tag}");
    let renote_id = format!("renote{tag}");
    let renote_uri = format!("{origin}/notes/{renote_id}");
    let target_uri = format!("{origin}/notes/{target_id}");
    let embedded = misskey_note(
        origin,
        &user_id,
        &target_id,
        "2024-05-01T00:00:00Z",
        "boosted :renote_emoji:",
    );
    let renote = json!({
        "id": renote_id,
        "createdAt": "2024-06-01T00:00:00Z",
        "renoteId": target_id,
        "renote": embedded,
        "user": { "id": user_id, "username": "user", "host": null }
    });
    install_notes(origin, &user_id, None, ScriptedNotes::Page(vec![renote]));
    let renote_url = format!("https://social.test/media/renote-emoji-{tag}");
    install_emoji("misskey.test", "renote_emoji", Some(&renote_url));

    let account = state
        .store()
        .account(&account.id)
        .await
        .expect("read account")
        .expect("account row");
    let budget = Budget::start(Duration::from_secs(5));
    let outcome = super::walk_within_policy(
        &state,
        &account,
        20,
        &budget,
        super::WalkPolicy::background(),
    )
    .await
    .expect("renote page walk");
    assert!(!outcome.failed);
    assert_eq!(
        outcome.account.remote_outbox_next.as_deref(),
        Some(misskey_cursor(&renote_id).as_str()),
        "a renotes-only page still stores rows and advances the cursor"
    );

    let wrapper = statuses::by_uri(&pool, &renote_uri)
        .await
        .expect("look up renote wrapper")
        .expect("renote wrapper stored");
    let target = statuses::by_uri(&pool, &target_uri)
        .await
        .expect("look up renote target")
        .expect("embedded renote target stored");
    assert_eq!(wrapper.reblog_of_id.as_deref(), Some(target.id.as_str()));
    assert_eq!(
        statuses::emojis_of(&pool, &target.id)
            .await
            .expect("read target emoji"),
        vec![StatusEmoji {
            shortcode: "renote_emoji".to_owned(),
            url: renote_url,
        }]
    );

    let body_id = format!("body{tag}");
    let body_uri = format!("{origin}/notes/{body_id}");
    install_notes(
        origin,
        &user_id,
        Some(&renote_id),
        ScriptedNotes::Page(vec![misskey_note(
            origin,
            &user_id,
            &body_id,
            "2024-04-01T00:00:00Z",
            "plain :body_emoji: text",
        )]),
    );
    let body_url = format!("https://social.test/media/body-emoji-{tag}");
    install_emoji("misskey.test", "body_emoji", Some(&body_url));

    let budget = Budget::start(Duration::from_secs(5));
    let outcome = super::walk_within_policy(
        &state,
        &outcome.account,
        20,
        &budget,
        super::WalkPolicy::background(),
    )
    .await
    .expect("next older page walk");
    assert_eq!(
        notes_requests(origin, &user_id),
        vec![None, Some(renote_id)]
    );
    let body = statuses::by_uri(&pool, &body_uri)
        .await
        .expect("look up body note")
        .expect("body note stored");
    assert_eq!(
        statuses::emojis_of(&pool, &body.id)
            .await
            .expect("read body emoji"),
        vec![StatusEmoji {
            shortcode: "body_emoji".to_owned(),
            url: body_url,
        }]
    );
    assert_eq!(
        outcome.account.remote_outbox_next.as_deref(),
        Some(misskey_cursor(&body_id).as_str())
    );
}

#[sqlx::test(migrations = "../store/migrations")]
async fn misskey_ingest_resolves_local_emojis_and_repairs_existing_rows_without_overwriting(
    pool: PgPool,
) {
    let state = test_state(pool.clone());
    let tag = unique_tag();
    let origin = "https://misskey.test";
    let user_id = format!("uid{tag}");
    let account = seed_remote_account(
        &pool,
        &format!("{origin}/users/{user_id}"),
        &format!("user{tag}"),
    )
    .await;

    let note_id = format!("emoji{tag}");
    let uri = format!("{origin}/notes/{note_id}");
    let existing = seed_stored_status(
        &pool,
        &account.id,
        &uri,
        "2024-01-01T00:00:00Z",
        "old :kept:",
    )
    .await;
    let kept_url = format!("https://social.test/media/kept-original-{tag}");
    statuses::replace_emojis(
        &pool,
        &existing.id,
        &[StatusEmoji {
            shortcode: "kept".to_owned(),
            url: kept_url.clone(),
        }],
    )
    .await
    .expect("seed existing emoji");
    install_emoji(
        "misskey.test",
        "kept",
        Some(&format!("https://social.test/media/kept-overwrite-{tag}")),
    );
    let new_url = format!("https://social.test/media/newlocal-{tag}");
    install_emoji("misskey.test", "newlocal", Some(&new_url));

    let notes = vec![misskey_note(
        origin,
        &user_id,
        &note_id,
        "2024-01-01T00:00:00Z",
        "new :kept: :newlocal:",
    )];
    let budget = Budget::start(Duration::from_secs(5));
    let mut fetches = Fetches::default();
    let stored = super::ingest::ingest_misskey_notes_page(
        &state,
        &account,
        &notes,
        origin,
        None,
        &budget,
        &mut fetches,
    )
    .await
    .expect("ingest misskey page");
    assert_eq!(
        stored, 0,
        "an existing status is refreshed, not counted as new"
    );
    let refreshed = statuses::by_uri(&pool, &uri)
        .await
        .expect("look up refreshed status")
        .expect("status still stored");
    assert_eq!(refreshed.id, existing.id);
    assert_eq!(
        statuses::emojis_of(&pool, &refreshed.id)
            .await
            .expect("read refreshed emoji"),
        vec![
            StatusEmoji {
                shortcode: "kept".to_owned(),
                url: kept_url.clone(),
            },
            StatusEmoji {
                shortcode: "newlocal".to_owned(),
                url: new_url,
            },
        ],
        "existing local emoji keeps its URL and missing ones are added once"
    );

    let fresh_id = format!("fresh{tag}");
    let fresh_uri = format!("{origin}/notes/{fresh_id}");
    let fresh_existing = seed_stored_status(
        &pool,
        &account.id,
        &fresh_uri,
        "2024-02-01T00:00:00Z",
        "existing :freshnew:",
    )
    .await;
    let fresh_url = format!("https://social.test/media/freshnew-{tag}");
    install_emoji("misskey.test", "freshnew", Some(&fresh_url));
    let fresh_notes = vec![misskey_note(
        origin,
        &user_id,
        &fresh_id,
        "2024-02-01T00:00:00Z",
        "existing :freshnew:",
    )];
    let fresh_budget = Budget::start(Duration::from_secs(5));
    let stored = super::ingest::ingest_misskey_recent_notes(
        &state,
        &account,
        &fresh_notes,
        origin,
        None,
        &fresh_budget,
        &mut fetches,
        None,
    )
    .await
    .expect("ingest fresh misskey page");
    assert_eq!(stored, 0, "freshness polling skips stored notes");
    assert_eq!(
        statuses::emojis_of(&pool, &fresh_existing.id)
            .await
            .expect("read repaired fresh emoji"),
        vec![StatusEmoji {
            shortcode: "freshnew".to_owned(),
            url: fresh_url,
        }],
        "the store_fresh_note existing-row path repairs missing emoji"
    );
}

#[sqlx::test(migrations = "../store/migrations")]
async fn misskey_history_retains_its_cursor_on_failure_and_local_truncation(pool: PgPool) {
    let state = test_state(pool.clone());
    let tag = unique_tag();
    let origin = "https://misskey.test";
    let (account, user_id) = seed_history_account(&pool, &tag, 20).await;
    let actor_uri = account.uri.clone().expect("actor uri");
    let anchor_id = format!("anchor{tag}");
    seed_stored_status(
        &pool,
        &account.id,
        &format!("{origin}/notes/{anchor_id}"),
        "2025-01-01T00:00:00Z",
        "anchor",
    )
    .await;
    let outbox_url = format!("{actor_uri}/outbox");
    crate::backfill::test_hook::install_json(&outbox_url, outbox_page(&outbox_url, Vec::new()));
    install_notes(origin, &user_id, None, ScriptedNotes::Failed);

    let account = state
        .store()
        .account(&account.id)
        .await
        .expect("read account")
        .expect("account row");
    let budget = Budget::start(Duration::from_secs(5));
    let outcome = super::walk_within_policy(
        &state,
        &account,
        20,
        &budget,
        super::WalkPolicy::background(),
    )
    .await
    .expect("failed walk");
    assert!(outcome.failed);
    assert_eq!(
        outcome.account.remote_outbox_next.as_deref(),
        Some(misskey_cursor("").as_str()),
        "a failed Misskey page keeps its resume marker"
    );
    assert!(outcome.account.remote_outbox_failed);

    let older = format!("older{tag}");
    install_notes(
        origin,
        &user_id,
        None,
        ScriptedNotes::Page(vec![misskey_note(
            origin,
            &user_id,
            &older,
            "2024-08-01T00:00:00Z",
            "older",
        )]),
    );
    let budget = Budget::start(Duration::from_secs(5));
    let outcome = super::walk_within_policy(
        &state,
        &outcome.account,
        20,
        &budget,
        super::WalkPolicy::background(),
    )
    .await
    .expect("retry walk");
    assert!(!outcome.failed);
    assert_eq!(
        outcome.account.remote_outbox_next.as_deref(),
        Some(misskey_cursor(&older).as_str())
    );

    let budget = Budget::start(Duration::ZERO);
    let truncated = super::walk_within_policy(
        &state,
        &outcome.account,
        20,
        &budget,
        super::WalkPolicy::background(),
    )
    .await
    .expect("truncated walk");
    assert!(truncated.truncated);
    assert!(!truncated.failed);
    assert_eq!(
        truncated.account.remote_outbox_next.as_deref(),
        Some(misskey_cursor(&older).as_str()),
        "a locally truncated walk keeps the same cursor for retry"
    );
    assert!(!truncated.account.remote_outbox_failed);
}

#[sqlx::test(migrations = "../store/migrations")]
async fn a_wrongly_completed_shortfall_profile_request_restarts_recovery(pool: PgPool) {
    let state = test_state(pool.clone());
    let tag = unique_tag();
    let origin = "https://misskey.test";
    let (account, user_id) = seed_history_account(&pool, &tag, 40).await;
    let actor_uri = account.uri.clone().expect("actor uri");
    let anchor_id = format!("anchor{tag}");
    seed_stored_status(
        &pool,
        &account.id,
        &format!("{origin}/notes/{anchor_id}"),
        "2025-01-01T00:00:00Z",
        "anchor",
    )
    .await;
    let outbox_url = format!("{actor_uri}/outbox");
    crate::backfill::test_hook::install_json(&outbox_url, outbox_page(&outbox_url, Vec::new()));
    let older = format!("recovered{tag}");
    install_notes(
        origin,
        &user_id,
        None,
        ScriptedNotes::Page(vec![misskey_note(
            origin,
            &user_id,
            &older,
            "2024-07-01T00:00:00Z",
            "recovered older",
        )]),
    );
    // The production shape after the old bug: a recently "completed" walk with no cursor
    // and a large reported shortfall.
    accounts::save_remote_outbox(&pool, &account.id, None, false)
        .await
        .expect("stamp recent outbox walk");
    backfill_orders::mark_complete(&pool, &account.id, backfill_orders::ORDER_NEWEST)
        .await
        .expect("mark order complete");
    let account = state
        .store()
        .account(&account.id)
        .await
        .expect("read account")
        .expect("account row");
    assert!(!crate::backfill::outbox_pending(&account));
    assert_eq!(account.remote_outbox_next, None);
    let account_id = account.id.clone();

    let account = crate::backfill::prepare_profile(
        &state,
        account,
        nodus_server_core::PageParams::default(),
        ProfileSort::Newest,
    )
    .await
    .expect("prepare profile");

    // An ordinary first-page read no longer schedules a speculative recovery walk.
    tokio::time::sleep(Duration::from_millis(100)).await;
    let row = state
        .store()
        .account(&account_id)
        .await
        .expect("read account")
        .expect("account row");
    assert_eq!(
        row.remote_outbox_next, None,
        "a first-page read must not start a recovery walk in the background"
    );

    // An explicit older-page cursor request may still resume the shortfall walk on demand.
    let recovered = crate::backfill::walk_outbox_step(&state, &account, 20)
        .await
        .expect("explicit recovery walk");
    assert_eq!(
        recovered.remote_outbox_next.as_deref(),
        Some(misskey_cursor(&older).as_str()),
        "the on-demand walk stores the Misskey continuation marker"
    );
    assert!(
        !crate::backfill::order_backfill_pending(&state, &recovered, ProfileSort::Newest).await,
        "the remaining cursor stays on-demand instead of making clients auto-poll"
    );
}

#[sqlx::test(migrations = "../store/migrations")]
async fn cursor_page_fetches_notes_strictly_older_without_moving_the_outbox_cursor(pool: PgPool) {
    let state = test_state(pool.clone());
    let tag = unique_tag();
    let origin = "https://misskey.test";
    let (account, user_id) = seed_history_account(&pool, &tag, 20).await;
    let saved_cursor = format!("https://misskey.test/users/{user_id}/outbox?page=9");
    accounts::save_remote_outbox(&pool, &account.id, Some(&saved_cursor), false)
        .await
        .expect("save historical outbox cursor");
    let account = state
        .store()
        .account(&account.id)
        .await
        .expect("read account")
        .expect("account row");

    let cursor_note_id = format!("cursor{tag}");
    let cursor_uri = format!("{origin}/notes/{cursor_note_id}");
    let cursor = seed_stored_status(
        &pool,
        &account.id,
        &cursor_uri,
        "2026-05-01T00:00:00Z",
        "cursor note",
    )
    .await;

    let older_id = format!("older{tag}");
    let newer_id = format!("newer{tag}");
    // Returned in the opposite order from canonical newest-first: the local page still
    // has to sort by (created_at, id) after storing.
    install_notes(
        origin,
        &user_id,
        Some(&cursor_note_id),
        ScriptedNotes::Page(vec![
            misskey_note(origin, &user_id, &older_id, "2026-04-01T00:00:00Z", "older"),
            misskey_note(
                origin,
                &user_id,
                &newer_id,
                "2026-04-02T00:00:00Z",
                "newer older",
            ),
        ]),
    );

    let params = nodus_server_core::PageParams {
        max_id: Some(cursor.id.parse().expect("cursor id")),
        limit: Some(2),
        ..nodus_server_core::PageParams::default()
    };
    let (after, fill) = crate::backfill::fill_older_profile_page(&state, account, params, 2)
        .await
        .expect("fill older page");
    assert!(fill.ran);
    assert!(
        fill.unresolved,
        "reaching the requested batch does not prove older notes are exhausted"
    );
    assert!(!fill.exhausted);
    assert_eq!(
        after.remote_outbox_next.as_deref(),
        Some(saved_cursor.as_str()),
        "cursor-anchored loading must not depend on or overwrite the saved full-history cursor"
    );
    assert_eq!(
        notes_requests(origin, &user_id),
        vec![Some(cursor_note_id.clone())],
        "the Misskey API is asked only for notes strictly older than the cursor note"
    );

    let page = statuses::account_statuses_page(
        &pool,
        &after.id,
        params,
        statuses::ProfileFilters::default(),
        ProfileSort::Newest,
        None,
        None,
    )
    .await
    .expect("canonical local page");
    let expected_newer = statuses::by_uri(&pool, &format!("{origin}/notes/{newer_id}"))
        .await
        .expect("look up newer older note")
        .expect("stored newer older note");
    let expected_older = statuses::by_uri(&pool, &format!("{origin}/notes/{older_id}"))
        .await
        .expect("look up oldest note")
        .expect("stored oldest note");
    let ids: Vec<&str> = page.items.iter().map(|row| row.id.as_str()).collect();
    assert_eq!(
        ids,
        vec![expected_newer.id.as_str(), expected_older.id.as_str()],
        "the re-queried page is sorted canonically, not in remote response order"
    );
}

#[sqlx::test(migrations = "../store/migrations")]
async fn cursor_page_ends_cleanly_when_the_origin_has_no_older_notes(pool: PgPool) {
    let state = test_state(pool.clone());
    let tag = unique_tag();
    let origin = "https://misskey.test";
    let (account, user_id) = seed_history_account(&pool, &tag, 20).await;
    let saved_cursor = format!("https://misskey.test/users/{user_id}/outbox?page=9");
    accounts::save_remote_outbox(&pool, &account.id, Some(&saved_cursor), false)
        .await
        .expect("save historical outbox cursor");
    let account = state
        .store()
        .account(&account.id)
        .await
        .expect("read account")
        .expect("account row");

    let cursor_note_id = format!("emptycursor{tag}");
    let cursor = seed_stored_status(
        &pool,
        &account.id,
        &format!("{origin}/notes/{cursor_note_id}"),
        "2026-05-01T00:00:00Z",
        "cursor note",
    )
    .await;
    install_notes(
        origin,
        &user_id,
        Some(&cursor_note_id),
        ScriptedNotes::Page(Vec::new()),
    );

    let params = nodus_server_core::PageParams {
        max_id: Some(cursor.id.parse().expect("cursor id")),
        limit: Some(2),
        ..nodus_server_core::PageParams::default()
    };
    let (after, fill) = crate::backfill::fill_older_profile_page(&state, account, params, 2)
        .await
        .expect("fill exhausted page");
    assert!(fill.ran);
    assert!(
        fill.exhausted,
        "an empty origin page proves the older history ended"
    );
    assert!(!fill.unresolved);
    assert_eq!(
        after.remote_outbox_next.as_deref(),
        Some(saved_cursor.as_str())
    );

    let page = crate::backfill::finish_page(
        &state,
        &after,
        params,
        statuses::StatusPage {
            items: Vec::new(),
            next_max_id: None,
        },
        fill,
    )
    .await
    .expect("finish exhausted page");
    assert!(
        page.next_max_id.is_none(),
        "genuine exhaustion returns no Link cursor instead of looping the same max_id"
    );
}

#[sqlx::test(migrations = "../store/migrations")]
async fn cursor_page_failure_keeps_the_resumable_cursor_and_pending_state(pool: PgPool) {
    let state = test_state(pool.clone());
    let tag = unique_tag();
    let origin = "https://misskey.test";
    let (account, user_id) = seed_history_account(&pool, &tag, 20).await;
    let account = state
        .store()
        .account(&account.id)
        .await
        .expect("read account")
        .expect("account row");
    let cursor_note_id = format!("failcursor{tag}");
    let cursor = seed_stored_status(
        &pool,
        &account.id,
        &format!("{origin}/notes/{cursor_note_id}"),
        "2026-05-01T00:00:00Z",
        "cursor note",
    )
    .await;
    install_notes(
        origin,
        &user_id,
        Some(&cursor_note_id),
        ScriptedNotes::Failed,
    );

    let params = nodus_server_core::PageParams {
        max_id: Some(cursor.id.parse().expect("cursor id")),
        limit: Some(2),
        ..nodus_server_core::PageParams::default()
    };
    let (after, fill) = crate::backfill::fill_older_profile_page(&state, account, params, 2)
        .await
        .expect("fill failed page");
    assert!(fill.ran);
    assert!(fill.unresolved);
    assert!(!fill.exhausted);

    let page = crate::backfill::finish_page(
        &state,
        &after,
        params,
        statuses::StatusPage {
            items: Vec::new(),
            next_max_id: None,
        },
        fill,
    )
    .await
    .expect("finish failed page");
    assert_eq!(
        page.next_max_id.as_deref(),
        Some(cursor.id.as_str()),
        "an unresolved older page keeps its cursor for retry"
    );
}

#[sqlx::test(migrations = "../store/migrations")]
async fn merging_status_emojis_notifies_live_clients_only_when_rows_are_added(pool: PgPool) {
    let state = test_state(pool.clone());
    let author = seed_remote_author(&pool).await;
    let note_uri = format!(
        "https://misskey.test/notes/notify{}",
        nodus_server_core::Id::new().to_string().to_lowercase()
    );
    let status_id = nodus_server_core::Id::new().to_string();
    let status = statuses::upsert_remote(
        &pool,
        &NewRemoteStatus {
            id: &status_id,
            account_id: &author.id,
            uri: &note_uri,
            content: "hello :blob:",
            content_html: "<p>hello :blob:</p>",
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
    .expect("seed status");
    let mut subscription = nodus_server_store::live::subscribe_account(&author.id);
    let emoji = StatusEmoji {
        shortcode: "blob".to_owned(),
        url: "https://social.test/media/blob-local".to_owned(),
    };

    assert!(
        crate::backfill::merge_status_emojis(&state, &status.id, &author.id, &[emoji.clone()])
            .await
    );
    let event = tokio::time::timeout(Duration::from_secs(2), subscription.recv())
        .await
        .expect("live event within timeout")
        .expect("live event");
    match &*event {
        nodus_server_store::live::LiveEvent::Update { status_id } => {
            assert_eq!(status_id, &status.id);
        }
        other => panic!("expected status update event, got {other:?}"),
    }

    assert!(
        !crate::backfill::merge_status_emojis(&state, &status.id, &author.id, &[emoji]).await,
        "which existing emoji are not re-added"
    );
    assert!(
        tokio::time::timeout(Duration::from_millis(100), subscription.recv())
            .await
            .is_err(),
        "adding no rows emits no duplicate status update"
    );
}
