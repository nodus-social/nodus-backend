//! Store-backed tests for on-demand resurrection of soft-deleted remote links.

use std::sync::atomic::Ordering;

use axum::body::Body;
use axum::http::{Request, StatusCode};
use axum::Router;
use chrono::Utc;
use http_body_util::BodyExt;
use serde_json::{json, Value};
use sqlx::PgPool;
use tower::ServiceExt;

use nodus_server_core::Id;
use nodus_server_store::accounts::{self, NewAccount, RemoteAccount};
use nodus_server_store::moderation::{self, NewDomainBlock};
use nodus_server_store::pauses::{self, NewDomainPause};
use nodus_server_store::remote_thread_backfill;
use nodus_server_store::status_refetch;
use nodus_server_store::statuses::{self, NewRemoteStatus, NewStatus};
use nodus_server_store::Store;

use super::is_pure_renote;
use super::test_hook::{install, TestFetchResponse};
use crate::state::{AppState, InstanceConfig};

fn test_state(pool: PgPool) -> AppState {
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

async fn seed_remote_account(pool: &PgPool, domain: &str, handle: &str) -> accounts::AccountRow {
    accounts::upsert_remote(
        pool,
        &RemoteAccount {
            uri: &format!("https://{domain}/users/{handle}"),
            username: handle,
            domain,
            display_name: handle,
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
}

async fn seed_remote_note(
    pool: &PgPool,
    account_id: &str,
    uri: &str,
    content: &str,
) -> statuses::StatusRow {
    let id = Id::new().to_string();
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
            created_at: Utc::now(),
            language: None,
        },
    )
    .await
    .expect("store remote note")
}

async fn seed_deleted_note(
    pool: &PgPool,
    account_id: &str,
    uri: &str,
    content: &str,
) -> statuses::StatusRow {
    let row = seed_remote_note(pool, account_id, uri, content).await;
    soft_delete(pool, &row.id).await;
    row
}

async fn soft_delete(pool: &PgPool, status_id: &str) {
    sqlx::query("UPDATE status SET deleted_at = now() WHERE id = $1")
        .bind(status_id)
        .execute(pool)
        .await
        .expect("soft-delete status");
}

fn ap_note(account_uri: &str, uri: &str, content: &str) -> Value {
    json!({
        "id": uri,
        "type": "Note",
        "attributedTo": account_uri,
        "content": format!("<p>{content}</p>"),
        "published": "2026-01-01T00:00:00Z",
        "to": ["https://www.w3.org/ns/activitystreams#Public"]
    })
}

async fn get_authorized(app: &Router, path: &str, token: &str) -> (StatusCode, Value) {
    let response = app
        .clone()
        .oneshot(
            Request::builder()
                .method("GET")
                .uri(path)
                .header(axum::http::header::AUTHORIZATION, format!("Bearer {token}"))
                .body(Body::empty())
                .expect("request"),
        )
        .await
        .expect("response");
    let status = response.status();
    let bytes = response
        .into_body()
        .collect()
        .await
        .expect("body")
        .to_bytes();
    let body = String::from_utf8_lossy(&bytes).into_owned();
    let value = serde_json::from_str(&body).unwrap_or(Value::String(body));
    (status, value)
}

async fn create_local_token(pool: &PgPool, label: &str) -> String {
    let account_id = accounts::insert(
        pool,
        &NewAccount {
            username: &format!("reader_{}_{}", label, Id::new()).to_lowercase(),
            display_name: "Reader",
            note: "",
            bot: false,
            locked: false,
        },
    )
    .await
    .expect("seed local reader")
    .id;
    let app_id = Id::new().to_string();
    let client_id = format!("test-client-{app_id}");
    let scopes = vec!["read:statuses".to_owned()];
    nodus_server_store::apps::register(
        pool,
        &app_id,
        &client_id,
        "unused",
        "test",
        None,
        &["urn:ietf:wg:oauth:2.0:oob".to_owned()],
        &scopes,
    )
    .await
    .expect("register test app");
    let token = format!("test-token-{}", Id::new());
    let digest = format!(
        "{:x}",
        <sha2::Sha256 as sha2::Digest>::digest(token.as_bytes())
    );
    sqlx::query(
        "INSERT INTO oauth_token (id, app_id, account_id, token_hash, scopes) \
         VALUES ($1, $2, $3, $4, $5)",
    )
    .bind(Id::new().to_string())
    .bind(&app_id)
    .bind(&account_id)
    .bind(&digest)
    .bind(&scopes)
    .execute(pool)
    .await
    .expect("insert test token");
    token
}

async fn get(app: &Router, path: &str) -> (StatusCode, Value) {
    let response = app
        .clone()
        .oneshot(
            Request::builder()
                .method("GET")
                .uri(path)
                .body(Body::empty())
                .expect("request"),
        )
        .await
        .expect("response");
    let status = response.status();
    let bytes = response
        .into_body()
        .collect()
        .await
        .expect("body")
        .to_bytes();
    let body = String::from_utf8_lossy(&bytes).into_owned();
    let value = serde_json::from_str(&body).unwrap_or(Value::String(body));
    (status, value)
}

fn content_of(dto: &Value) -> String {
    dto.get("content")
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_owned()
}

#[sqlx::test(migrations = "../store/migrations")]
async fn a_deleted_remote_status_resurrects_on_get_and_live_reads_do_not_fetch_again(pool: PgPool) {
    let state = test_state(pool.clone());
    let app = crate::router(state.clone());
    let alice = seed_remote_account(&pool, "remote.test", "alice").await;
    let uri = format!("https://remote.test/notes/{}", Id::new());
    let row = seed_deleted_note(&pool, &alice.id, &uri, "old body").await;
    let calls = install(
        &uri,
        TestFetchResponse::ActivityPub(ap_note(
            alice.uri.as_deref().expect("actor uri"),
            &uri,
            "restored body",
        )),
    );

    let (status, body) = get(&app, &format!("/api/v1/statuses/{}", row.id)).await;
    assert_eq!(status, StatusCode::OK, "status read failed: {body}");
    assert!(
        content_of(&body).contains("restored body"),
        "resurrected DTO carries fresh content: {body}"
    );
    assert_eq!(calls.load(Ordering::SeqCst), 1, "one origin read");
    let live = statuses::by_id(&pool, &row.id)
        .await
        .expect("read live")
        .expect("row restored live");
    assert!(live.content.contains("restored body"));
    assert!(statuses::by_id_including_deleted(&pool, &row.id)
        .await
        .expect("read tombstone")
        .expect("row")
        .deleted_at
        .is_none());

    let (status, _) = get(&app, &format!("/api/v1/statuses/{}", row.id)).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        calls.load(Ordering::SeqCst),
        1,
        "a live read never calls the origin again"
    );
}

#[sqlx::test(migrations = "../store/migrations")]
async fn a_deleted_remote_status_resurrects_on_a_context_read(pool: PgPool) {
    let state = test_state(pool.clone());
    let app = crate::router(state);
    let alice = seed_remote_account(&pool, "remote.test", "alice").await;
    let uri = format!("https://remote.test/notes/{}", Id::new());
    let row = seed_deleted_note(&pool, &alice.id, &uri, "old reply").await;
    remote_thread_backfill::mark_complete(&pool, &row.id)
        .await
        .expect("throttle thread crawl");
    let calls = install(
        &uri,
        TestFetchResponse::ActivityPub(ap_note(
            alice.uri.as_deref().expect("actor uri"),
            &uri,
            "restored reply",
        )),
    );

    let (status, body) = get(&app, &format!("/api/v1/statuses/{}/context", row.id)).await;
    assert_eq!(status, StatusCode::OK, "context read failed: {body}");
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    let live = statuses::by_id(&pool, &row.id)
        .await
        .expect("read live")
        .expect("row restored live");
    assert!(live.content.contains("restored reply"));
}

#[sqlx::test(migrations = "../store/migrations")]
async fn the_ssr_status_page_also_resurrects_a_deleted_remote_status(pool: PgPool) {
    let state = test_state(pool.clone());
    let app = crate::router(state);
    let alice = seed_remote_account(&pool, "remote.test", "alice").await;
    let uri = format!("https://remote.test/notes/{}", Id::new());
    let row = seed_deleted_note(&pool, &alice.id, &uri, "old page body").await;
    remote_thread_backfill::mark_complete(&pool, &row.id)
        .await
        .expect("throttle thread crawl");
    let calls = install(
        &uri,
        TestFetchResponse::ActivityPub(ap_note(
            alice.uri.as_deref().expect("actor uri"),
            &uri,
            "restored page body",
        )),
    );

    let (status, body) = get(&app, &format!("/api/v1/pages/status/{}", row.id)).await;
    assert_eq!(status, StatusCode::OK, "page read failed: {body}");
    assert!(
        content_of(&body["status"]).contains("restored page body"),
        "page DTO carries restored content: {body}"
    );
    assert_eq!(calls.load(Ordering::SeqCst), 1);
}

#[sqlx::test(migrations = "../store/migrations")]
async fn a_gone_or_unavailable_fetch_keeps_the_row_deleted_and_backs_off(pool: PgPool) {
    let state = test_state(pool.clone());
    let app = crate::router(state);
    let alice = seed_remote_account(&pool, "remote.test", "alice").await;
    let cases = [
        (TestFetchResponse::Gone, "the post origin reported it gone"),
        (
            TestFetchResponse::Unavailable,
            "the post document could not be fetched",
        ),
    ];
    for (response, expected_error) in cases {
        let uri = format!("https://remote.test/notes/{}", Id::new());
        let row = seed_deleted_note(&pool, &alice.id, &uri, "dead body").await;
        let calls = install(&uri, response);

        let (status, _) = get(&app, &format!("/api/v1/statuses/{}", row.id)).await;
        assert_eq!(status, StatusCode::NOT_FOUND);
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        assert!(
            statuses::by_id(&pool, &row.id)
                .await
                .expect("read live")
                .is_none(),
            "a dead link must not be resurrected"
        );
        let backoff = status_refetch::state(&pool, &row.id)
            .await
            .expect("read cooldown")
            .expect("failed attempt recorded");
        assert!(backoff.failed);
        assert_eq!(backoff.last_error.as_deref(), Some(expected_error));

        let (status, _) = get(&app, &format!("/api/v1/statuses/{}", row.id)).await;
        assert_eq!(status, StatusCode::NOT_FOUND);
        assert_eq!(
            calls.load(Ordering::SeqCst),
            1,
            "the cooldown prevents an immediate second fetch"
        );
    }
}

#[sqlx::test(migrations = "../store/migrations")]
async fn a_local_deleted_status_stays_404(pool: PgPool) {
    let state = test_state(pool.clone());
    let app = crate::router(state);
    let local = accounts::insert(
        &pool,
        &NewAccount {
            username: &format!("local_{}", Id::new()).to_lowercase(),
            display_name: "Local",
            note: "",
            bot: false,
            locked: false,
        },
    )
    .await
    .expect("seed local account")
    .id;
    let id = Id::new().to_string();
    statuses::create(
        &pool,
        &NewStatus {
            id: &id,
            account_id: &local,
            content: "local post",
            content_html: "local post",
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
    .expect("create local status");
    soft_delete(&pool, &id).await;

    let (status, _) = get(&app, &format!("/api/v1/statuses/{id}")).await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    assert!(statuses::by_id(&pool, &id)
        .await
        .expect("read local")
        .is_none());
}

#[sqlx::test(migrations = "../store/migrations")]
async fn a_paused_or_blocked_domain_skips_the_refetch(pool: PgPool) {
    let state = test_state(pool.clone());
    let app = crate::router(state);
    let alice = seed_remote_account(&pool, "remote.test", "alice").await;
    let uri = format!("https://remote.test/notes/{}", Id::new());
    let row = seed_deleted_note(&pool, &alice.id, &uri, "paused body").await;
    let calls = install(
        &uri,
        TestFetchResponse::ActivityPub(ap_note(
            alice.uri.as_deref().expect("actor uri"),
            &uri,
            "restored after pause",
        )),
    );
    pauses::upsert(
        &pool,
        &NewDomainPause {
            domain: "remote.test",
            reason: "maintenance",
            expires_at: None,
            created_by: None,
        },
    )
    .await
    .expect("pause domain");
    let (status, _) = get(&app, &format!("/api/v1/statuses/{}", row.id)).await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    assert_eq!(
        calls.load(Ordering::SeqCst),
        0,
        "paused domain makes no request"
    );
    assert!(statuses::by_id(&pool, &row.id)
        .await
        .expect("read paused")
        .is_none());

    pauses::lift(&pool, "remote.test")
        .await
        .expect("lift pause");
    let (status, body) = get(&app, &format!("/api/v1/statuses/{}", row.id)).await;
    assert_eq!(status, StatusCode::OK, "unpaused link resolves: {body}");
    assert_eq!(calls.load(Ordering::SeqCst), 1);

    let blocked_author = seed_remote_account(&pool, "blocked.test", "bob").await;
    let blocked_uri = format!("https://blocked.test/notes/{}", Id::new());
    let blocked_row =
        seed_deleted_note(&pool, &blocked_author.id, &blocked_uri, "blocked body").await;
    let blocked_calls = install(
        &blocked_uri,
        TestFetchResponse::ActivityPub(ap_note(
            blocked_author.uri.as_deref().expect("actor uri"),
            &blocked_uri,
            "should not fetch",
        )),
    );
    moderation::create_block(
        &pool,
        &NewDomainBlock {
            domain: "blocked.test",
            severity: "suspend",
            reject_media: false,
            reject_reports: false,
            obfuscate: false,
            public_comment: "",
        },
    )
    .await
    .expect("block domain");
    let (status, _) = get(&app, &format!("/api/v1/statuses/{}", blocked_row.id)).await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    assert_eq!(
        blocked_calls.load(Ordering::SeqCst),
        0,
        "blocked domain makes no request"
    );
    assert!(statuses::by_id(&pool, &blocked_row.id)
        .await
        .expect("read blocked")
        .is_none());
}

#[sqlx::test(migrations = "../store/migrations")]
async fn a_deleted_boost_wrapper_restores_its_deleted_original(pool: PgPool) {
    let state = test_state(pool.clone());
    let app = crate::router(state);
    let alice = seed_remote_account(&pool, "remote.test", "alice").await;
    let bob = seed_remote_account(&pool, "remote.test", "bob").await;
    let original_uri = format!("https://remote.test/notes/{}", Id::new());
    let original = seed_remote_note(&pool, &alice.id, &original_uri, "old original").await;
    let wrapper_id = Id::new().to_string();
    let (wrapper, created) = statuses::reblog_remote_status(
        &pool,
        &bob.id,
        &original.id,
        Some(&wrapper_id),
        Some(&format!("https://remote.test/announce/{}", Id::new())),
    )
    .await
    .expect("create boost wrapper")
    .expect("wrapper row");
    assert!(created);
    soft_delete(&pool, &original.id).await;
    soft_delete(&pool, &wrapper.id).await;
    sqlx::query("DELETE FROM status_boost WHERE boost_status_id = $1")
        .bind(&wrapper.id)
        .execute(&pool)
        .await
        .expect("remove boost edge like prune");
    let calls = install(
        &original_uri,
        TestFetchResponse::ActivityPub(ap_note(
            alice.uri.as_deref().expect("actor uri"),
            &original_uri,
            "original restored",
        )),
    );

    let (status, body) = get(&app, &format!("/api/v1/statuses/{}", wrapper.id)).await;
    assert_eq!(status, StatusCode::OK, "boost read failed: {body}");
    assert!(
        content_of(&body["reblog"]).contains("original restored"),
        "boost paints the restored original: {body}"
    );
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    let restored_original = statuses::by_id(&pool, &original.id)
        .await
        .expect("read original")
        .expect("original restored live");
    assert!(restored_original.content.contains("original restored"));
    assert!(statuses::by_id(&pool, &wrapper.id)
        .await
        .expect("read wrapper")
        .is_some());
    assert_eq!(
        sqlx::query_scalar::<_, i64>(
            "SELECT count(*) FROM status_boost WHERE status_id = $1 AND boost_status_id = $2",
        )
        .bind(&original.id)
        .bind(&wrapper.id)
        .fetch_one(&pool)
        .await
        .expect("read edge"),
        1
    );

    let (status, _) = get(&app, &format!("/api/v1/statuses/{}", original.id)).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(calls.load(Ordering::SeqCst), 1);
}

#[sqlx::test(migrations = "../store/migrations")]
async fn a_misskey_note_is_resurrected_from_its_notes_api_payload(pool: PgPool) {
    let state = test_state(pool.clone());
    let app = crate::router(state);
    let alice = seed_remote_account(&pool, "misskey.test", "alice").await;
    let note_id = Id::new().to_string();
    let uri = format!("https://misskey.test/notes/{note_id}");
    let row = seed_deleted_note(&pool, &alice.id, &uri, "old misskey body").await;
    let calls = install(
        &uri,
        TestFetchResponse::Misskey(json!({
            "id": note_id,
            "text": "hello from misskey",
            "createdAt": "2026-03-01T00:00:00.000Z",
            "reactionCount": 7,
            "user": { "id": "alice", "username": "alice" }
        })),
    );

    let (status, body) = get(&app, &format!("/api/v1/statuses/{}", row.id)).await;
    assert_eq!(status, StatusCode::OK, "Misskey resurrect failed: {body}");
    assert!(
        content_of(&body).contains("hello from misskey"),
        "Misskey text restored: {body}"
    );
    assert_eq!(body["favourites_count"], 7, "payload counters are kept");
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert!(statuses::by_id(&pool, &row.id)
        .await
        .expect("read live")
        .is_some());
}

#[sqlx::test(migrations = "../store/migrations")]
async fn a_misskey_pure_renote_links_and_restores_its_live_target(pool: PgPool) {
    let state = test_state(pool.clone());
    let app = crate::router(state);
    let alice = seed_remote_account(&pool, "misskey.test", "alice").await;
    let bob = seed_remote_account(&pool, "misskey.test", "bob").await;
    let target_id = Id::new().to_string();
    let target_uri = format!("https://misskey.test/notes/{target_id}");
    let target = seed_remote_note(&pool, &bob.id, &target_uri, "target body").await;
    let renote_id = Id::new().to_string();
    let renote_uri = format!("https://misskey.test/notes/{renote_id}");
    let wrapper = seed_deleted_note(&pool, &alice.id, &renote_uri, "").await;
    let calls = install(
        &renote_uri,
        TestFetchResponse::Misskey(json!({
            "id": renote_id,
            "renoteId": target_id,
            "createdAt": "2026-03-01T00:00:00.000Z",
            "user": { "id": "alice", "username": "alice" }
        })),
    );

    let (status, body) = get(&app, &format!("/api/v1/statuses/{}", wrapper.id)).await;
    assert_eq!(status, StatusCode::OK, "pure renote read failed: {body}");
    assert!(
        content_of(&body["reblog"]).contains("target body"),
        "pure renote paints its target: {body}"
    );
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    let live = statuses::by_id(&pool, &wrapper.id)
        .await
        .expect("read wrapper")
        .expect("wrapper restored live");
    assert_eq!(live.reblog_of_id.as_deref(), Some(target.id.as_str()));
    assert!(statuses::by_id(&pool, &target.id)
        .await
        .expect("read target")
        .is_some());
}

#[sqlx::test(migrations = "../store/migrations")]
async fn media_and_references_are_recreated_on_resurrect(pool: PgPool) {
    let state = test_state(pool.clone());
    let alice = seed_remote_account(&pool, "remote.test", "alice").await;
    let uri = format!("https://remote.test/notes/{}", Id::new());
    let row = seed_deleted_note(&pool, &alice.id, &uri, "old media body").await;
    let document = json!({
        "id": uri,
        "type": "Note",
        "attributedTo": alice.uri,
        "content": "<p>restored with media</p>",
        "published": "2026-01-01T00:00:00Z",
        "to": ["https://www.w3.org/ns/activitystreams#Public"],
        "attachment": [{
            "type": "Image",
            "url": "https://remote.test/media/pic.png",
            "mediaType": "image/png",
            "blurhash": "LEHV6nWB2yk8pyo0adR*.7kCMdnj"
        }],
        "tag": [
            { "type": "Hashtag", "name": "#Restored" },
            { "type": "Emoji", "name": ":smile:", "icon": {
                "type": "Image", "url": "https://social.test/media/emoji-smile"
            }}
        ]
    });
    install(&uri, TestFetchResponse::ActivityPub(document));

    let restored = super::visible_status(&state, None, &row.id)
        .await
        .expect("resurrect visible status");
    assert!(restored.content.contains("restored with media"));
    let media = nodus_server_store::media::by_status(&pool, &row.id)
        .await
        .expect("read restored media");
    assert_eq!(media.len(), 1, "attachment row is recreated");
    assert!(media[0].remote);
    assert_eq!(
        media[0].remote_url.as_deref(),
        Some("https://remote.test/media/pic.png")
    );
    let tags = statuses::tags_of(&pool, &row.id)
        .await
        .expect("read restored tags");
    assert_eq!(tags, vec!["restored".to_owned()]);
    let emojis = statuses::emojis_of(&pool, &row.id)
        .await
        .expect("read restored emoji");
    assert!(
        emojis.iter().any(|emoji| emoji.shortcode == "smile"),
        "custom emoji is recreated: {emojis:?}"
    );
}

#[test]
fn pure_renote_detection_requires_an_empty_body_and_a_target() {
    assert!(is_pure_renote(&json!({
        "id": "r1",
        "renoteId": "n1",
        "text": null,
        "files": []
    })));
    assert!(!is_pure_renote(&json!({
        "id": "q1",
        "renoteId": "n1",
        "text": "quote body"
    })));
    assert!(!is_pure_renote(&json!({ "id": "n1", "text": "plain" })));
}

#[sqlx::test(migrations = "../store/migrations")]
async fn a_signed_in_link_open_also_resurrects(pool: PgPool) {
    let state = test_state(pool.clone());
    let app = crate::router(state);
    let token = create_local_token(&pool, "signedin").await;
    let alice = seed_remote_account(&pool, "remote.test", "alice").await;
    let uri = format!("https://remote.test/notes/{}", Id::new());
    let row = seed_deleted_note(&pool, &alice.id, &uri, "old signed-in body").await;
    let calls = install(
        &uri,
        TestFetchResponse::ActivityPub(ap_note(
            alice.uri.as_deref().expect("actor uri"),
            &uri,
            "restored signed-in body",
        )),
    );

    let (status, body) =
        get_authorized(&app, &format!("/api/v1/statuses/{}", row.id), &token).await;
    assert_eq!(status, StatusCode::OK, "signed-in read failed: {body}");
    assert!(content_of(&body).contains("restored signed-in body"));
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert!(statuses::by_id(&pool, &row.id)
        .await
        .expect("read live")
        .is_some());
}
