//! Background freshness polling for followed remote accounts.
//!
//! A peer can stop delivering `Create`/`Announce` activities while its API and actor
//! endpoints remain readable (misskey.io suspends delivery to a host manually). This
//! worker asks the newest page for each followed remote account on a jittered schedule and
//! stores what is new, so the home timelines converge without inbound delivery.
//!
//! One replica per tick is elected with a transaction-scoped PostgreSQL advisory lock.
//! Accounts rotate through `follow_freshness.checked_at`, so the rotation is shared by
//! every replica and survives restarts. Polled rows are stored in backfill mode: media
//! metadata is kept, but bytes are fetched only when somebody views the post.

use std::time::Duration;

use rand::Rng as _;
use sqlx::PgPool;

use nodus_server_store::accounts::AccountRow;
use nodus_server_store::social;
use nodus_server_store::{pauses, statuses};

use crate::backfill::{self, Budget};
use crate::remote::Signer;
use crate::state::AppState;

/// Shortest gap between two freshness ticks, in seconds.
const MIN_TICK_SECS: u64 = 60;
/// Longest gap between two freshness ticks, in seconds.
const MAX_TICK_SECS: u64 = 120;
/// Wait before the first tick so startup work settles.
const STARTUP_DELAY: Duration = Duration::from_secs(20);
/// Remote accounts one tick may poll.
const BATCH_LIMIT: i64 = 20;
/// Pause between accounts so one tick stays polite to every peer.
const ACCOUNT_SPACING: Duration = Duration::from_secs(1);
/// Wall-clock budget for one account's poll.
const ACCOUNT_BUDGET: Duration = Duration::from_secs(12);
/// `users/notes` page size: the newest notes, renotes and replies.
const MISSKEY_RECENT_LIMIT: u32 = 20;
/// Cross-replica PostgreSQL advisory lock for one freshness tick.
const FRESHNESS_LOCK_KEY: i64 = 0x6E6F_6475_7366_7265;

/// What one account poll did, for logging and tests.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum RefreshOutcome {
    Refreshed { new_statuses: usize },
    Failed,
    Skipped,
}

#[derive(Debug, Default, PartialEq, Eq)]
struct TickReport {
    attempted: usize,
    new_statuses: usize,
}

/// Periodically polls followed remote accounts for posts newer than what is stored.
pub(crate) async fn run(state: AppState) {
    tokio::time::sleep(STARTUP_DELAY).await;
    loop {
        tick_once(&state).await;
        tokio::time::sleep(tick_delay()).await;
    }
}

/// A jittered interval in `MIN_TICK_SECS..=MAX_TICK_SECS` so replicas do not line up.
fn tick_delay() -> Duration {
    let secs = rand::rng().random_range(MIN_TICK_SECS..=MAX_TICK_SECS);
    Duration::from_secs(secs)
}

async fn tick_once(state: &AppState) {
    let pool = state.store().pool();
    match try_acquire_freshness_lock(pool).await {
        Ok(Some(tx)) => {
            let report = run_tick(state).await;
            if report.attempted > 0 {
                tracing::debug!(
                    accounts = report.attempted,
                    new_statuses = report.new_statuses,
                    "followed account freshness tick finished"
                );
            }
            if let Err(error) = tx.commit().await {
                tracing::debug!(%error, "could not release follow freshness advisory lock");
            }
        }
        Ok(None) => {
            tracing::debug!("another API replica holds the follow freshness lock");
        }
        Err(error) => {
            tracing::debug!(%error, "could not acquire follow freshness advisory lock");
        }
    }
}

async fn run_tick(state: &AppState) -> TickReport {
    let pool = state.store().pool();
    let accounts = match social::followed_remote_accounts(pool, BATCH_LIMIT).await {
        Ok(accounts) => accounts,
        Err(error) => {
            tracing::warn!(%error, "could not list followed remote accounts for freshness");
            return TickReport::default();
        }
    };
    let signer = backfill::signer(state).await;
    let mut report = TickReport::default();
    for account in accounts {
        let Some(domain) = account.domain.as_deref() else {
            continue;
        };
        // A pause can be created between selection and this account's turn.
        if pauses::in_force(pool, domain).await.unwrap_or(false) {
            tracing::debug!(
                account = %account.id,
                %domain,
                "skipped freshness poll for a paused domain"
            );
            continue;
        }
        if report.attempted > 0 {
            tokio::time::sleep(ACCOUNT_SPACING).await;
        }
        let budget = Budget::start(ACCOUNT_BUDGET);
        let outcome = refresh_account(state, &account, signer.as_ref(), &budget).await;
        if outcome == RefreshOutcome::Skipped {
            continue;
        }
        report.attempted += 1;
        if let RefreshOutcome::Refreshed { new_statuses } = outcome {
            report.new_statuses += new_statuses;
            if new_statuses > 0 {
                tracing::debug!(
                    account = %account.id,
                    %domain,
                    new_statuses,
                    "stored fresh followed-account posts"
                );
            }
        }
        if let Err(error) = social::mark_followed_account_checked(pool, &account.id).await {
            tracing::debug!(
                account = %account.id,
                %error,
                "could not stamp follow freshness rotation"
            );
        }
    }
    report
}

/// Polls one followed remote account through its Misskey API or its outbox top page.
async fn refresh_account(
    state: &AppState,
    account: &AccountRow,
    signer: Option<&Signer>,
    budget: &Budget,
) -> RefreshOutcome {
    let Some(domain) = account.domain.as_deref() else {
        return RefreshOutcome::Skipped;
    };
    let pool = state.store().pool();
    if pauses::in_force(pool, domain).await.unwrap_or(false) {
        return RefreshOutcome::Skipped;
    }
    let newer_than = statuses::latest_status_at(pool, &account.id)
        .await
        .ok()
        .flatten();
    if let Some(actor_uri) = account.uri.as_deref() {
        if let Some((origin, host, user_id)) = backfill::misskey_user_target(account, actor_uri) {
            if looks_like_misskey(account, &user_id) {
                match backfill::fetch_recent_user_notes(
                    state,
                    &origin,
                    &host,
                    &user_id,
                    MISSKEY_RECENT_LIMIT,
                    signer,
                    budget,
                )
                .await
                {
                    backfill::UserNotesOutcome::Notes(notes) => {
                        return match backfill::ingest_recent_misskey_notes(
                            state, account, &notes, &origin, signer, budget, newer_than,
                        )
                        .await
                        {
                            Ok(new_statuses) => RefreshOutcome::Refreshed { new_statuses },
                            Err(error) => {
                                tracing::debug!(
                                    account = %account.id,
                                    message = error.message(),
                                    "skipped a fresh Misskey notes page"
                                );
                                RefreshOutcome::Failed
                            }
                        };
                    }
                    backfill::UserNotesOutcome::Unsupported => {
                        tracing::debug!(
                            account = %account.id,
                            %host,
                            "peer did not answer the Misskey notes API; checking its outbox"
                        );
                    }
                    backfill::UserNotesOutcome::Failed => return RefreshOutcome::Failed,
                }
            }
        }
    }
    match backfill::refresh_recent_outbox(state, account, signer, budget, newer_than).await {
        Ok(new_statuses) => RefreshOutcome::Refreshed { new_statuses },
        Err(error) => {
            tracing::debug!(
                account = %account.id,
                message = error.message(),
                "freshness outbox refresh failed"
            );
            RefreshOutcome::Failed
        }
    }
}

/// Whether an account's actor URI names an opaque Misskey user id instead of Mastodon's
/// `/users/<username>` path, or its history walker already identified a Misskey host.
fn looks_like_misskey(account: &AccountRow, user_id: &str) -> bool {
    looks_like_misskey_identity(
        &account.username,
        user_id,
        account.remote_outbox_next.as_deref(),
    )
}

fn looks_like_misskey_identity(username: &str, user_id: &str, outbox_next: Option<&str>) -> bool {
    !user_id.eq_ignore_ascii_case(username)
        || outbox_next.is_some_and(|next| next.starts_with("misskey-until:"))
}

/// Takes the cross-replica advisory lock for one freshness tick.
///
/// Transaction-scoped, so committing releases it without leaking a session lock into the
/// connection pool.
async fn try_acquire_freshness_lock(
    pool: &PgPool,
) -> Result<Option<sqlx::Transaction<'static, sqlx::Postgres>>, sqlx::Error> {
    let mut tx = pool.begin().await?;
    let acquired: bool = sqlx::query_scalar("SELECT pg_try_advisory_xact_lock($1)")
        .bind(FRESHNESS_LOCK_KEY)
        .fetch_one(&mut *tx)
        .await?;
    if acquired {
        Ok(Some(tx))
    } else {
        tx.rollback().await?;
        Ok(None)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::{Duration as ChronoDuration, Utc};
    use serde_json::json;
    use sqlx::PgPool;

    use nodus_server_store::accounts::{self, RemoteAccount};
    use nodus_server_store::social::follow;
    use nodus_server_store::Store;

    use crate::state::InstanceConfig;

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

    async fn seed_local(pool: &PgPool, username: &str) -> AccountRow {
        accounts::insert(
            pool,
            &accounts::NewAccount {
                username,
                display_name: username,
                note: "",
                bot: false,
                locked: false,
            },
        )
        .await
        .expect("seed local account")
    }

    async fn seed_remote(pool: &PgPool, domain: &str, username: &str, uri: &str) -> AccountRow {
        let inbox = format!("{uri}/inbox");
        accounts::upsert_remote(
            pool,
            &RemoteAccount {
                uri,
                username,
                domain,
                display_name: username,
                note: "",
                avatar_url: None,
                header_url: None,
                inbox_url: Some(inbox.as_str()),
                shared_inbox_url: None,
                public_key_pem: None,
                locked: false,
                bot: false,
            },
        )
        .await
        .expect("seed remote account")
    }

    #[test]
    fn misskey_detection_uses_opaque_user_ids_and_history_markers() {
        assert!(looks_like_misskey_identity("alice", "9abc123", None));
        assert!(!looks_like_misskey_identity("alice", "alice", None));
        assert!(looks_like_misskey_identity(
            "alice",
            "alice",
            Some("misskey-until:9abc123")
        ));
    }

    #[test]
    fn the_tick_interval_stays_inside_the_jitter_window() {
        for _ in 0..32 {
            let delay = tick_delay();
            assert!(delay >= Duration::from_secs(MIN_TICK_SECS));
            assert!(delay <= Duration::from_secs(MAX_TICK_SECS));
        }
    }

    #[sqlx::test(migrations = "../store/migrations")]
    async fn selection_deduplicates_rotates_and_respects_cap(pool: PgPool) {
        let ada = seed_local(&pool, "ada").await;
        let eve = seed_local(&pool, "eve").await;
        let first = seed_remote(
            &pool,
            "misskey.test",
            "first",
            "https://misskey.test/users/first",
        )
        .await;
        let second = seed_remote(
            &pool,
            "misskey.test",
            "second",
            "https://misskey.test/users/second",
        )
        .await;
        let third = seed_remote(
            &pool,
            "other.test",
            "third",
            "https://other.test/users/third",
        )
        .await;
        // Both local accounts follow `first`: it must still appear once.
        follow(&pool, &ada.id, &first.id, true, false)
            .await
            .expect("follow first");
        follow(&pool, &eve.id, &first.id, true, false)
            .await
            .expect("follow first again");
        follow(&pool, &ada.id, &second.id, true, false)
            .await
            .expect("follow second");
        follow(&pool, &ada.id, &third.id, true, false)
            .await
            .expect("follow third");

        let all = social::followed_remote_accounts(&pool, 20)
            .await
            .expect("select followed");
        assert_eq!(all.len(), 3, "one row per followed remote account");
        assert_eq!(
            all.iter().filter(|row| row.id == first.id).count(),
            1,
            "two follows of one remote account select it once"
        );

        let capped = social::followed_remote_accounts(&pool, 2)
            .await
            .expect("select capped");
        assert_eq!(capped.len(), 2, "the cap is the tick batch limit");
        let skipped = third.id.clone();
        for row in &capped {
            social::mark_followed_account_checked(&pool, &row.id)
                .await
                .expect("mark checked");
        }
        let next = social::followed_remote_accounts(&pool, 2)
            .await
            .expect("select next rotation");
        assert_eq!(next.len(), 2);
        assert_eq!(
            next[0].id, skipped,
            "checked accounts rotate behind unchecked ones"
        );
    }

    #[sqlx::test(migrations = "../store/migrations")]
    async fn selection_skips_non_followed_pending_and_paused(pool: PgPool) {
        let ada = seed_local(&pool, "ada").await;
        let accepted = seed_remote(
            &pool,
            "accepted.test",
            "one",
            "https://accepted.test/users/one",
        )
        .await;
        let pending = seed_remote(
            &pool,
            "pending.test",
            "two",
            "https://pending.test/users/two",
        )
        .await;
        let unpaused_other = seed_remote(
            &pool,
            "paused.test",
            "three",
            "https://paused.test/users/three",
        )
        .await;
        follow(&pool, &ada.id, &accepted.id, true, false)
            .await
            .expect("follow accepted");
        follow(&pool, &ada.id, &pending.id, true, false)
            .await
            .expect("follow pending");
        sqlx::query("UPDATE follow SET state = 'pending' WHERE target_account_id = $1")
            .bind(&pending.id)
            .execute(&pool)
            .await
            .expect("mark follow pending");
        follow(&pool, &ada.id, &unpaused_other.id, true, false)
            .await
            .expect("follow paused-about-to-be");
        pauses::upsert(
            &pool,
            &pauses::NewDomainPause {
                domain: "paused.test",
                reason: "test",
                expires_at: None,
                created_by: None,
            },
        )
        .await
        .expect("pause domain");

        let selected = social::followed_remote_accounts(&pool, 20)
            .await
            .expect("select followed");
        let ids: Vec<&str> = selected.iter().map(|row| row.id.as_str()).collect();
        assert_eq!(ids, vec![accepted.id.as_str()]);
        assert!(!ids.contains(&pending.id.as_str()));
        assert!(!ids.contains(&unpaused_other.id.as_str()));
    }

    #[sqlx::test(migrations = "../store/migrations")]
    async fn refresh_skips_a_paused_domain_without_a_request(pool: PgPool) {
        let state = test_state(pool.clone());
        let account = seed_remote(
            &pool,
            "paused.test",
            "three",
            "https://paused.test/users/three",
        )
        .await;
        pauses::upsert(
            &pool,
            &pauses::NewDomainPause {
                domain: "paused.test",
                reason: "test",
                expires_at: None,
                created_by: None,
            },
        )
        .await
        .expect("pause domain");
        let budget = Budget::start(Duration::from_secs(1));
        let outcome = refresh_account(&state, &account, None, &budget).await;
        assert_eq!(outcome, RefreshOutcome::Skipped);
    }

    #[sqlx::test(migrations = "../store/migrations")]
    async fn misskey_notes_are_mapped_deduplicated_and_renotes_become_boosts(pool: PgPool) {
        let state = test_state(pool.clone());
        let origin = "https://misskey.test";
        let alice = seed_remote(
            &pool,
            "misskey.test",
            "alice",
            "https://misskey.test/users/uid-alice",
        )
        .await;
        let _bob = seed_remote(
            &pool,
            "misskey.test",
            "bob",
            "https://misskey.test/users/uid-bob",
        )
        .await;
        let published = Utc::now() - ChronoDuration::minutes(1);
        let created = published.to_rfc3339();
        let notes = vec![
            json!({
                "id": "note-fresh",
                "createdAt": created,
                "text": "fresh text",
                "visibility": "public",
                "user": { "id": "uid-alice", "username": "alice", "host": null },
                "reactions": { "👍": 2 }
            }),
            json!({
                "id": "renote-fresh",
                "createdAt": created,
                "text": "",
                "visibility": "public",
                "renoteId": "note-boosted",
                "user": { "id": "uid-alice", "username": "alice", "host": null },
                "renote": {
                    "id": "note-boosted",
                    "createdAt": created,
                    "text": "boosted text",
                    "visibility": "public",
                    "user": { "id": "uid-bob", "username": "bob", "host": null }
                }
            }),
        ];
        let budget = Budget::start(Duration::from_secs(2));
        let first = backfill::ingest_recent_misskey_notes(
            &state, &alice, &notes, origin, None, &budget, None,
        )
        .await
        .expect("ingest recent notes");
        assert_eq!(first, 2, "one note and one boost wrapper");

        let fresh = statuses::by_uri(&pool, "https://misskey.test/notes/note-fresh")
            .await
            .expect("look up fresh note")
            .expect("fresh note stored");
        assert!(fresh.content.contains("fresh text"));

        let boosted = statuses::by_uri(&pool, "https://misskey.test/notes/note-boosted")
            .await
            .expect("look up boosted note")
            .expect("boosted target stored");
        assert!(boosted.content.contains("boosted text"));

        let renote = statuses::by_uri(&pool, "https://misskey.test/notes/renote-fresh")
            .await
            .expect("look up boost wrapper")
            .expect("boost wrapper stored");
        assert_eq!(renote.reblog_of_id.as_deref(), Some(boosted.id.as_str()));
        assert_eq!(renote.account_id, alice.id);
        assert_eq!(
            renote.created_at.timestamp_millis(),
            published.timestamp_millis()
        );

        // Polling the same page again stores nothing new.
        let second = backfill::ingest_recent_misskey_notes(
            &state, &alice, &notes, origin, None, &budget, None,
        )
        .await
        .expect("ingest repeated notes");
        assert_eq!(second, 0, "existing notes and boosts are skipped");

        // An already stored note is not overwritten by a later API spelling.
        let mut changed = notes.clone();
        changed[0]["text"] = json!("changed text");
        let third = backfill::ingest_recent_misskey_notes(
            &state, &alice, &changed, origin, None, &budget, None,
        )
        .await
        .expect("ingest changed note");
        assert_eq!(third, 0);
        let after = statuses::by_uri(&pool, "https://misskey.test/notes/note-fresh")
            .await
            .expect("look up unchanged note")
            .expect("note still stored");
        assert!(after.content.contains("fresh text"));
        assert!(!after.content.contains("changed text"));
        let wrapper_again = statuses::by_uri(&pool, "https://misskey.test/notes/renote-fresh")
            .await
            .expect("look up wrapper again")
            .expect("wrapper still stored");
        assert_eq!(wrapper_again.id, renote.id);
    }

    #[sqlx::test(migrations = "../store/migrations")]
    async fn activitypub_outbox_page_maps_new_notes_and_announces_once(pool: PgPool) {
        let state = test_state(pool.clone());
        let alice = seed_remote(
            &pool,
            "mastodon.test",
            "alice",
            "https://mastodon.test/users/alice",
        )
        .await;
        let published = Utc::now() - ChronoDuration::minutes(1);
        let old = (published - ChronoDuration::hours(1)).to_rfc3339();
        let created = published.to_rfc3339();
        let page = json!({
            "type": "OrderedCollectionPage",
            "orderedItems": [
                {
                    "type": "Create",
                    "object": {
                        "id": "https://mastodon.test/notes/fresh-ap",
                        "type": "Note",
                        "attributedTo": "https://mastodon.test/users/alice",
                        "published": created,
                        "content": "<p>ap fresh</p>",
                        "to": ["https://www.w3.org/ns/activitystreams#Public"]
                    }
                },
                {
                    "type": "Announce",
                    "id": "https://mastodon.test/users/alice/activities/boost-ap",
                    "published": created,
                    "object": {
                        "id": "https://mastodon.test/notes/boosted-ap",
                        "type": "Note",
                        "attributedTo": "https://mastodon.test/users/alice",
                        "published": old,
                        "content": "<p>boosted ap</p>",
                        "to": ["https://www.w3.org/ns/activitystreams#Public"]
                    }
                },
                {
                    "type": "Create",
                    "object": {
                        "id": "https://mastodon.test/notes/old-ap",
                        "type": "Note",
                        "attributedTo": "https://mastodon.test/users/alice",
                        "published": old,
                        "content": "<p>old ap</p>",
                        "to": ["https://www.w3.org/ns/activitystreams#Public"]
                    }
                }
            ]
        });
        let budget = Budget::start(Duration::from_secs(12));
        let first = backfill::ingest_recent_outbox_page(
            &state,
            &alice,
            &page,
            None,
            &budget,
            Some(published),
        )
        .await
        .expect("ingest outbox page");
        assert_eq!(first, 2, "one fresh note and one announce");
        let note = statuses::by_uri(&pool, "https://mastodon.test/notes/fresh-ap")
            .await
            .expect("look up fresh ap note")
            .expect("fresh ap note stored");
        assert!(note.content.contains("ap fresh"));
        let original = statuses::by_uri(&pool, "https://mastodon.test/notes/boosted-ap")
            .await
            .expect("look up boosted ap note")
            .expect("boosted ap target stored");
        let wrapper = statuses::by_uri(
            &pool,
            "https://mastodon.test/users/alice/activities/boost-ap",
        )
        .await
        .expect("look up announce wrapper")
        .expect("announce wrapper stored");
        assert_eq!(wrapper.reblog_of_id.as_deref(), Some(original.id.as_str()));
        assert!(
            statuses::by_uri(&pool, "https://mastodon.test/notes/old-ap")
                .await
                .expect("look up old ap note")
                .is_none(),
            "a note older than the watermark is skipped"
        );
        let repeated = backfill::ingest_recent_outbox_page(
            &state,
            &alice,
            &page,
            None,
            &budget,
            Some(published),
        )
        .await
        .expect("ingest repeated outbox page");
        assert_eq!(repeated, 0, "already stored items are not counted again");
    }

    #[sqlx::test(migrations = "../store/migrations")]
    async fn watermark_skips_older_notes_and_keeps_newer_ones(pool: PgPool) {
        let state = test_state(pool.clone());
        let origin = "https://misskey.test";
        let alice = seed_remote(
            &pool,
            "misskey.test",
            "alice",
            "https://misskey.test/users/uid-alice",
        )
        .await;
        let watermark = Utc::now();
        let old = (watermark - ChronoDuration::hours(2)).to_rfc3339();
        let new = (watermark + ChronoDuration::minutes(1)).to_rfc3339();
        let notes = vec![
            json!({
                "id": "note-old",
                "createdAt": old,
                "text": "old",
                "visibility": "public",
                "user": { "id": "uid-alice", "username": "alice", "host": null }
            }),
            json!({
                "id": "note-new",
                "createdAt": new,
                "text": "new",
                "visibility": "public",
                "user": { "id": "uid-alice", "username": "alice", "host": null }
            }),
        ];
        let budget = Budget::start(Duration::from_secs(2));
        let stored = backfill::ingest_recent_misskey_notes(
            &state,
            &alice,
            &notes,
            origin,
            None,
            &budget,
            Some(watermark),
        )
        .await
        .expect("ingest with watermark");
        assert_eq!(stored, 1);
        assert!(
            statuses::by_uri(&pool, "https://misskey.test/notes/note-old")
                .await
                .expect("look up old")
                .is_none()
        );
        assert!(
            statuses::by_uri(&pool, "https://misskey.test/notes/note-new")
                .await
                .expect("look up new")
                .is_some()
        );
    }
}
