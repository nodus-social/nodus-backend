//! Storing what one outbox page published.
//!
//! Every row goes through the path an inbound activity uses: `ingest_note_with_id` for a
//! note, `reblog_remote_status` for a boost. One bad item is skipped and logged; it never
//! fails the page it came on.

use std::time::Duration as StdDuration;

use chrono::{DateTime, Utc};
use serde_json::Value;

use nodus_server_core::Id;
use nodus_server_store::accounts::AccountRow;
use nodus_server_store::statuses::{self, StatusRow};

use super::page::{page_items, OutboxItem};
use crate::backfill::{fetchable_url, get_json, within, Budget};
use crate::error::ApiResult;
use crate::remote::Signer;
use crate::state::AppState;

/// How deep a reply chain is followed into the local store.
const REPLY_DEPTH_MAX: usize = 3;
/// How many parent objects one request may fetch to keep a thread readable.
const REPLY_FETCHES_MAX: usize = 2;
/// How many boosted notes one request may fetch: an outbox page of boosts by strangers
/// would otherwise be a page of outbound requests.
const BOOST_FETCHES_MAX: usize = 2;
/// How much of the request budget optional side fetches (boosts, reply parents) may spend.
const ENRICHMENT_BUDGET: StdDuration = StdDuration::from_secs(2);
/// How much of the request budget must be left after the page read before optional side
/// fetches are attempted at all: a slow page replies with the inline posts it has.
const ENRICHMENT_RESERVE: StdDuration = StdDuration::from_secs(3);
/// How much of a request budget Misskey local-emoji resolution may spend on one page.
const EMOJI_RESOLVE_BUDGET: StdDuration = StdDuration::from_secs(2);
/// How much budget must remain before local-emoji resolution is attempted at all.
const EMOJI_RESOLVE_RESERVE: StdDuration = StdDuration::from_secs(1);
/// How far ahead of this instance's clock a peer's publication time may be before the
/// row is placed at the Unix epoch instead. Minutes of skew are normal; a date far in the
/// future would pin a post to the top of the account's profile for good.
const FUTURE_SKEW_MS: i64 = 24 * 60 * 60 * 1_000;

/// How many object fetches one walk has spent, so a page of boosts cannot become a crawl.
#[derive(Debug, Default)]
pub(super) struct Fetches {
    boosts: usize,
    replies: usize,
}

/// One `Announce` reduced to the fields storing a boost needs.
#[derive(Clone, Copy)]
struct BoostParts<'a> {
    activity_id: Option<&'a str>,
    target: &'a str,
    embedded: Option<&'a Value>,
    published: Option<&'a str>,
}

/// Safety margin before `now` when reconciling the first outbox page, preventing a race
/// against an inbound ActivityPub delivery that has not appeared in the peer's outbox yet.
const RECONCILE_FIRST_PAGE_GRACE_SECS: i64 = 60;

/// Computes the `(after, before)` timestamp bounds for reconciling a complete outbox page
/// against locally cached remote notes.
pub(super) fn reconcile_window(
    is_first_page: bool,
    dated_notes: usize,
    min_at: Option<DateTime<Utc>>,
    max_at: Option<DateTime<Utc>>,
    now: DateTime<Utc>,
) -> Option<(DateTime<Utc>, DateTime<Utc>)> {
    let min_at = min_at?;
    if is_first_page {
        let before = now - chrono::Duration::seconds(RECONCILE_FIRST_PAGE_GRACE_SECS);
        return (min_at < before).then_some((min_at, before));
    }
    let max_at = max_at?;
    (dated_notes >= 2 && min_at < max_at).then_some((min_at, max_at))
}

fn note_published_at(note: &Value, now: DateTime<Utc>) -> Option<DateTime<Utc>> {
    let raw = note.get("published").and_then(Value::as_str)?;
    let parsed = DateTime::parse_from_rfc3339(raw).ok()?.with_timezone(&Utc);
    let max_allowed = now + chrono::Duration::days(1);
    (parsed <= max_allowed).then_some(parsed)
}

/// Stores every item of one page, ignoring the items that fail, and returns how many rows
/// were new.
///
/// Every row keeps an id dated to when it was published, so the page can be stored in any
/// order and still leave the local profile ordered by the account's own chronology. A row
/// refreshed in place is not new and is not counted; backfilled rows are historical and
/// are not published as per-row live events.
pub(super) async fn ingest_page(
    state: &AppState,
    account: &AccountRow,
    document: &Value,
    signer: Option<&Signer>,
    budget: &Budget,
    fetches: &mut Fetches,
    is_first_page: bool,
) -> ApiResult<usize> {
    // Inline notes are stored regardless; only boost targets and reply parents leave this
    // instance, and that optional work runs inside a small share of what the page left.
    let enrichment = budget.optional(ENRICHMENT_BUDGET, ENRICHMENT_RESERVE);
    let now = Utc::now();
    let mut new_statuses = 0usize;
    let mut seen_note_uris = Vec::new();
    let mut min_published: Option<DateTime<Utc>> = None;
    let mut max_published: Option<DateTime<Utc>> = None;
    let mut dated_notes = 0usize;
    let mut completed = true;
    for item in page_items(document) {
        if budget.left().is_none() {
            completed = false;
            break;
        }
        let row = match &item {
            OutboxItem::Note(note) => {
                if let Some(uri) = note.get("id").and_then(Value::as_str) {
                    if !uri.is_empty() {
                        seen_note_uris.push(uri.to_owned());
                    }
                }
                if let Some(at) = note_published_at(note, now) {
                    dated_notes += 1;
                    min_published = Some(min_published.map_or(at, |cur| cur.min(at)));
                    max_published = Some(max_published.map_or(at, |cur| cur.max(at)));
                }
                store_note(state, account, note, signer, &enrichment, fetches).await?
            }
            OutboxItem::Boost {
                activity_id,
                target,
                published,
                embedded,
            } => {
                let boost = BoostParts {
                    activity_id: activity_id.as_deref(),
                    target,
                    embedded: embedded.as_ref(),
                    published: published.as_deref(),
                };
                store_boost(state, account, boost, signer, &enrichment, fetches).await?
            }
        };
        if row.is_some() {
            new_statuses += 1;
        }
    }
    if completed && !seen_note_uris.is_empty() {
        if let Some((after, before)) = reconcile_window(
            is_first_page,
            dated_notes,
            min_published,
            max_published,
            now,
        ) {
            match statuses::reconcile_remote_outbox_window(
                state.store().pool(),
                &account.id,
                after,
                before,
                &seen_note_uris,
            )
            .await
            {
                Ok(deleted_ids) => {
                    for deleted_id in deleted_ids {
                        nodus_server_store::live::status_deleted(&account.id, &deleted_id, &[]);
                    }
                }
                Err(error) => {
                    tracing::warn!(
                        account = %account.id,
                        %error,
                        "outbox window reconciliation failed"
                    );
                }
            }
        }
    }
    Ok(new_statuses)
}

/// Stores only the items of one outbox page that are new and newer than `newer_than`.
///
/// Used by the followed-account freshness worker reading the newest page without moving
/// the historical cursor; no window reconciliation runs because one top page is not a
/// complete history window.
pub(super) async fn ingest_fresh_page(
    state: &AppState,
    account: &AccountRow,
    document: &Value,
    signer: Option<&Signer>,
    budget: &Budget,
    fetches: &mut Fetches,
    newer_than: Option<DateTime<Utc>>,
) -> ApiResult<usize> {
    let enrichment = budget.optional(ENRICHMENT_BUDGET, ENRICHMENT_RESERVE);
    let mut new_statuses = 0usize;
    for item in page_items(document) {
        if budget.left().is_none() {
            break;
        }
        match &item {
            OutboxItem::Note(note) => {
                if older_than(note, "published", newer_than) {
                    continue;
                }
                if store_fresh_note(state, account, note, signer, &enrichment, fetches)
                    .await?
                    .is_some()
                {
                    new_statuses += 1;
                }
            }
            OutboxItem::Boost {
                activity_id,
                target,
                published,
                embedded,
            } => {
                if timestamp_older_than(published.as_deref(), newer_than) {
                    continue;
                }
                if let Some(id) = activity_id.as_deref() {
                    if statuses::by_uri(state.store().pool(), id).await?.is_some() {
                        continue;
                    }
                }
                let boost = BoostParts {
                    activity_id: activity_id.as_deref(),
                    target,
                    embedded: embedded.as_ref(),
                    published: published.as_deref(),
                };
                if store_boost(state, account, boost, signer, &enrichment, fetches)
                    .await?
                    .is_some()
                {
                    new_statuses += 1;
                }
            }
        }
    }
    Ok(new_statuses)
}

/// Whether a note field's RFC 3339 timestamp is strictly older than `newer_than`.
fn older_than(note: &Value, field: &str, newer_than: Option<DateTime<Utc>>) -> bool {
    timestamp_older_than(note.get(field).and_then(Value::as_str), newer_than)
}

/// Whether an optional RFC 3339 timestamp is strictly older than `newer_than`.
fn timestamp_older_than(raw: Option<&str>, newer_than: Option<DateTime<Utc>>) -> bool {
    let (Some(raw), Some(newer_than)) = (raw, newer_than) else {
        return false;
    };
    DateTime::parse_from_rfc3339(raw.trim()).is_ok_and(|at| at.with_timezone(&Utc) < newer_than)
}

/// Stores one note only when it is not stored yet; an already stored note gets any missing
/// custom emoji from the fresh document merged into its stored rows without replacing what
/// is already there.
pub(super) async fn store_fresh_note(
    state: &AppState,
    account: &AccountRow,
    note: &Value,
    signer: Option<&Signer>,
    budget: &Budget,
    fetches: &mut Fetches,
) -> ApiResult<Option<StatusRow>> {
    let Some(uri) = note.get("id").and_then(Value::as_str) else {
        return Ok(None);
    };
    let pool = state.store().pool();
    if let Some(existing) = statuses::by_uri(pool, uri).await? {
        if existing.account_id == account.id {
            let emojis = crate::activitypub::status_emojis_from_document(note);
            crate::backfill::merge_status_emojis(
                state,
                &existing.id,
                &existing.account_id,
                &emojis,
            )
            .await;
        }
        return Ok(None);
    }
    ensure_replies(state, note, signer, budget, fetches).await;
    if let Err(error) = ingest_published(state, account, note, signer, budget).await {
        tracing::debug!(note = %uri, message = error.message(), "skipped a fresh note");
        return Ok(None);
    }
    Ok(statuses::by_uri(pool, uri).await?)
}

fn document_mentions_shortcode(document: &Value, shortcode: &str) -> bool {
    let token = format!(":{shortcode}:");
    ["content", "summary"].iter().any(|field| {
        document
            .get(*field)
            .and_then(Value::as_str)
            .is_some_and(|text| text.contains(&token))
    })
}

/// Existing stored emoji keep their URLs; document emoji add any missing shortcodes.
fn merge_emoji_rows(
    preserved: Vec<statuses::StatusEmoji>,
    document: Vec<statuses::StatusEmoji>,
) -> Vec<statuses::StatusEmoji> {
    let mut seen: std::collections::HashSet<String> = preserved
        .iter()
        .map(|emoji| emoji.shortcode.clone())
        .collect();
    let mut merged = preserved;
    for emoji in document {
        if seen.insert(emoji.shortcode.clone()) {
            merged.push(emoji);
        }
    }
    merged
}

/// Stores one note from the outbox, after making sure the chain it replies into is here.
///
/// `None` when the note is already stored, or when the peer's object is not one this
/// instance accepts: one bad item must not fail the page it came on. An already stored
/// note owned by the same account is refreshed in place by `activitypub::refresh_note`,
/// so a repaired outbox fixes old rows without minting a second status or bumping the
/// stored row's edit history when nothing changed.
pub(super) async fn store_note(
    state: &AppState,
    account: &AccountRow,
    note: &Value,
    signer: Option<&Signer>,
    budget: &Budget,
    fetches: &mut Fetches,
) -> ApiResult<Option<StatusRow>> {
    let Some(uri) = note.get("id").and_then(Value::as_str) else {
        return Ok(None);
    };
    let pool = state.store().pool();
    if let Some(existing) = statuses::by_uri(pool, uri).await? {
        if existing.account_id == account.id {
            let preserved = if existing.content.contains(':') || existing.spoiler_text.contains(':')
            {
                statuses::emojis_of(pool, &existing.id)
                    .await
                    .unwrap_or_default()
                    .into_iter()
                    .filter(|emoji| document_mentions_shortcode(note, &emoji.shortcode))
                    .collect()
            } else {
                Vec::new()
            };
            let quote_fetch = crate::quote::QuoteFetch::Follow { signer, budget };
            if let Err(error) = crate::activitypub::refresh_note_in_mode(
                state,
                account,
                note,
                quote_fetch,
                crate::activitypub::IngestMode::Backfill,
            )
            .await
            {
                tracing::debug!(
                    note = %uri,
                    message = error.message(),
                    "skipped an outbox note refresh"
                );
            }
            let document_emojis = crate::activitypub::status_emojis_from_document(note);
            if preserved.is_empty() {
                crate::backfill::merge_status_emojis(
                    state,
                    &existing.id,
                    &existing.account_id,
                    &document_emojis,
                )
                .await;
            } else {
                // A refresh replaces the reference rows from the document; put the stored
                // rows' original URLs back first (e.g. locally resolved Misskey emoji the
                // API note omitted) and then add any new document emoji.
                let merged = merge_emoji_rows(preserved, document_emojis);
                match statuses::replace_emojis(pool, &existing.id, &merged).await {
                    Ok(()) => {
                        let state = state.clone();
                        let owner = existing.account_id.clone();
                        let status_id = existing.id.clone();
                        tokio::spawn(async move {
                            crate::federated_media::federate_status_emoji_urls(
                                &state, &owner, &status_id,
                            )
                            .await;
                        });
                    }
                    Err(error) => {
                        tracing::debug!(
                            note = %uri,
                            %error,
                            "could not restore preserved status emoji"
                        );
                    }
                }
            }
        }
        return Ok(None);
    }
    ensure_replies(state, note, signer, budget, fetches).await;
    if let Err(error) = ingest_published(state, account, note, signer, budget).await {
        tracing::debug!(note = %uri, message = error.message(), "skipped an outbox note");
        return Ok(None);
    }
    Ok(statuses::by_uri(pool, uri).await?)
}

/// Stores one note object under an id dated to when it was published.
async fn ingest_published(
    state: &AppState,
    author: &AccountRow,
    note: &Value,
    signer: Option<&Signer>,
    budget: &Budget,
) -> ApiResult<()> {
    let id = note
        .get("id")
        .and_then(Value::as_str)
        .map(|uri| published_id(uri, note.get("published").and_then(Value::as_str)));
    let quote_fetch = crate::quote::QuoteFetch::Follow { signer, budget };
    crate::activitypub::ingest_note_backfill(state, author, note, id.as_deref(), quote_fetch).await
}

/// The deterministic id a remote note is stored under: publication time in the timestamp
/// bits and a hash of its canonical URI in the entropy bits.
///
/// A profile page orders by id, and an id is otherwise minted when the row is written — so
/// a note fetched months late would sort above every note already here, and the `max_id` a
/// client sends back for "load older" would name the wrong boundary once the older page
/// was stored. Hashing the canonical URI makes every Nodus instance derive the same id for
/// the same note, so `/@handle@host/<id>` links stay replicable instead of naming one
/// instance's random state. `published` is parsed as RFC 3339; a missing, unreadable or
/// far-future time places the row at the Unix epoch, which keeps the id deterministic
/// without pinning a peer's bad clock to the top of the profile.
pub(crate) fn published_id(uri: &str, published: Option<&str>) -> String {
    Id::deterministic(uri, published_millis(published)).to_string()
}

/// The deterministic id a remote boost wrapper is stored under.
///
/// The `Announce` activity's own id names it when the peer published one; otherwise the
/// boosted note and publication time name it. The booster is always part of the identity,
/// so another actor reusing an activity id cannot collide with this row, and the distinct
/// `announce:` prefix keeps a boost from sharing an id with the note it wraps. The
/// timestamp is the announcement's publication time, so a backfilled boost sorts beside
/// the account's own chronology.
pub(crate) fn boost_id(
    activity_id: Option<&str>,
    actor_uri: &str,
    target_uri: &str,
    published: Option<&str>,
) -> String {
    let identity = match activity_id.filter(|id| !id.is_empty()) {
        Some(id) => format!("announce:{actor_uri}\n{id}"),
        None => format!(
            "announce:{actor_uri}\n{target_uri}\n{}",
            published.unwrap_or_default()
        ),
    };
    published_id(&identity, published)
}

/// The canonical URI a boost wrapper row may carry: the `Announce` activity id when the
/// peer published a usable http(s) one.
///
/// The boosted note's URI is deliberately not substituted. It already belongs to the
/// original row's UNIQUE `uri`, so reusing it on the wrapper would either collide or make
/// the wrapper and the original indistinguishable to `by_uri`; when no activity id is
/// present the wrapper stores no `uri` and the API renders the original's canonical URL.
pub(crate) fn boost_uri(activity_id: Option<&str>) -> Option<&str> {
    activity_id.filter(|uri| uri.starts_with("http://") || uri.starts_with("https://"))
}

/// Publication milliseconds for a deterministic id, or `0` when the time is unusable.
///
/// `0` is the Unix epoch: a row with no trustworthy time sorts at the bottom instead of
/// the top. A date more than [`FUTURE_SKEW_MS`] ahead of this instance's clock is treated
/// the same way, because a peer whose clock runs fast must not pin its post to the top of
/// the profile; a value past [`Id::MAX_TIMESTAMP_MS`] cannot be encoded in a ULID at all.
fn published_millis(published: Option<&str>) -> u64 {
    let Some(millis) = published
        .and_then(|raw| chrono::DateTime::parse_from_rfc3339(raw).ok())
        .and_then(|at| u64::try_from(at.timestamp_millis()).ok())
    else {
        return 0;
    };
    if millis > Id::MAX_TIMESTAMP_MS || millis > future_limit_ms() {
        return 0;
    }
    millis
}

/// The newest publication time whose id this instance will accept as a date.
fn future_limit_ms() -> u64 {
    let now = u64::try_from(Utc::now().timestamp_millis()).unwrap_or(0);
    now.saturating_add(u64::try_from(FUTURE_SKEW_MS).unwrap_or(0))
}

/// Stores one boost: stores the announced note when it is not here yet, from the embedded
/// object or by fetching it, then wraps it.
///
/// `None` when the target cannot be stored — a blocked domain, an author whose actor
/// document does not answer — and when the boost is already stored.
async fn store_boost(
    state: &AppState,
    account: &AccountRow,
    boost: BoostParts<'_>,
    signer: Option<&Signer>,
    budget: &Budget,
    fetches: &mut Fetches,
) -> ApiResult<Option<StatusRow>> {
    let BoostParts {
        activity_id,
        target,
        embedded,
        published,
    } = boost;
    let pool = state.store().pool();
    let original = match statuses::by_uri(pool, target).await? {
        Some(row) => Some(row),
        None => match embedded {
            Some(note) => store_boosted_note(state, target, note, signer, budget, fetches).await?,
            None => fetch_boosted(state, target, signer, budget, fetches).await?,
        },
    };
    let Some(original) = original else {
        return Ok(None);
    };
    let actor_uri = account.uri.as_deref().unwrap_or(&account.id);
    let id = boost_id(activity_id, actor_uri, target, published);
    let wrapper_uri = boost_uri(activity_id);
    let Some((row, created)) =
        statuses::reblog_remote_status(pool, &account.id, &original.id, Some(&id), wrapper_uri)
            .await?
    else {
        return Ok(None);
    };
    // Historical boosts fetched while walking an outbox are stored for the profile and
    // graph, but must not be pushed into followers' live home timelines as if new.
    Ok(created.then_some(row))
}

/// Fetches a boosted note and stores it and its author.
async fn fetch_boosted(
    state: &AppState,
    target: &str,
    signer: Option<&Signer>,
    budget: &Budget,
    fetches: &mut Fetches,
) -> ApiResult<Option<StatusRow>> {
    if fetches.boosts >= BOOST_FETCHES_MAX {
        return Ok(None);
    }
    let Some(url) = fetchable_url(target) else {
        return Ok(None);
    };
    let Some(host) = url.host_str().map(str::to_ascii_lowercase) else {
        return Ok(None);
    };
    fetches.boosts += 1;
    let Some(document) = get_json(state, &url, &host, signer, budget).await else {
        return Ok(None);
    };
    store_boosted_note(state, target, &document, signer, budget, fetches).await
}

/// Stores a boosted note whose document the `Announce` already carried, so the note itself
/// costs no fetch; only an author this instance has never seen is still resolved.
async fn store_boosted_note(
    state: &AppState,
    target: &str,
    document: &Value,
    signer: Option<&Signer>,
    budget: &Budget,
    fetches: &mut Fetches,
) -> ApiResult<Option<StatusRow>> {
    let Some(author_uri) = attributed_to(document) else {
        return Ok(None);
    };
    let Some(author) = within(
        budget,
        crate::activitypub::ensure_remote_actor_guarded(state, author_uri),
    )
    .await
    else {
        tracing::debug!(target, "skipped a boost whose author could not be resolved");
        return Ok(None);
    };
    ensure_replies(state, document, signer, budget, fetches).await;
    if let Err(error) = ingest_published(state, &author, document, signer, budget).await {
        tracing::debug!(target, message = error.message(), "skipped a boosted note");
        return Ok(None);
    }
    Ok(statuses::by_uri(state.store().pool(), target).await?)
}

/// Fetches the parents a note replies to, so the thread is not broken.
///
/// `ingest_note` links a reply to a parent it already holds, and a parent fetched later
/// would leave the reply in the wrong place forever. Depth and the number of fetches are
/// both capped, and every failure is ignored: a missing parent makes the post a root here,
/// which is still the post.
async fn ensure_replies(
    state: &AppState,
    note: &Value,
    signer: Option<&Signer>,
    budget: &Budget,
    fetches: &mut Fetches,
) {
    let mut chain = Vec::new();
    let mut parent = note
        .get("inReplyTo")
        .and_then(Value::as_str)
        .map(str::to_owned);
    while let Some(uri) = parent.take() {
        if chain.len() >= REPLY_DEPTH_MAX || fetches.replies >= REPLY_FETCHES_MAX {
            break;
        }
        let Some(url) = fetchable_url(&uri) else {
            break;
        };
        let Some(host) = url.host_str().map(str::to_ascii_lowercase) else {
            break;
        };
        if statuses::by_uri(state.store().pool(), &uri)
            .await
            .ok()
            .flatten()
            .is_some()
        {
            break;
        }
        fetches.replies += 1;
        let Some(document) = get_json(state, &url, &host, signer, budget).await else {
            break;
        };
        let Some(author_uri) = attributed_to(&document) else {
            break;
        };
        let Some(author) = within(
            budget,
            crate::activitypub::ensure_remote_actor_guarded(state, author_uri),
        )
        .await
        else {
            break;
        };
        parent = document
            .get("inReplyTo")
            .and_then(Value::as_str)
            .map(str::to_owned);
        chain.push((document, author));
    }
    // Outermost parent first, so every reply finds the one it answers.
    for (document, author) in chain.iter().rev() {
        if let Err(error) = ingest_published(state, author, document, signer, budget).await {
            tracing::debug!(message = error.message(), "skipped a reply parent");
        }
    }
}

/// Stores one page of Misskey `users/notes` results in the backfill ingest mode.
///
/// Misskey's ActivityPub outbox can stop far short of `notesCount`; the instance API
/// pages the full history and includes the note counters inline. This function maps each
/// API note to the same `ActivityPub` shape the ordinary ingest path reads, wraps pure
/// renotes as deterministic boosts, and records the inline counters as fresh scores so
/// `sort=liked|boosted` never treats them as unknown.
pub(super) async fn ingest_misskey_notes_page(
    state: &AppState,
    account: &AccountRow,
    notes: &[Value],
    origin: &str,
    signer: Option<&Signer>,
    budget: &Budget,
    fetches: &mut Fetches,
) -> ApiResult<usize> {
    ingest_misskey_notes(
        state, account, notes, origin, signer, budget, fetches, false, None,
    )
    .await
}

/// Stores the newest Misskey API notes for freshness polling: stored rows are skipped,
/// notes older than `newer_than` are ignored, and pure renotes still become boosts.
#[allow(clippy::too_many_arguments)]
pub(super) async fn ingest_misskey_recent_notes(
    state: &AppState,
    account: &AccountRow,
    notes: &[Value],
    origin: &str,
    signer: Option<&Signer>,
    budget: &Budget,
    fetches: &mut Fetches,
    newer_than: Option<DateTime<Utc>>,
) -> ApiResult<usize> {
    ingest_misskey_notes(
        state, account, notes, origin, signer, budget, fetches, true, newer_than,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
async fn ingest_misskey_notes(
    state: &AppState,
    account: &AccountRow,
    notes: &[Value],
    origin: &str,
    signer: Option<&Signer>,
    budget: &Budget,
    fetches: &mut Fetches,
    skip_existing: bool,
    newer_than: Option<DateTime<Utc>>,
) -> ApiResult<usize> {
    let host = url::Url::parse(origin)
        .ok()
        .and_then(|url| url.host_str().map(str::to_ascii_lowercase))
        .unwrap_or_default();
    let emoji_budget = budget.optional(EMOJI_RESOLVE_BUDGET, EMOJI_RESOLVE_RESERVE);
    let mut new_statuses = 0usize;
    for note in notes {
        if budget.left().is_none() {
            break;
        }
        let Some(uri) = crate::backfill::misskey_note_uri(note, origin) else {
            continue;
        };
        if older_than(note, "createdAt", newer_than) {
            continue;
        }
        let text_empty = note
            .get("text")
            .and_then(Value::as_str)
            .is_none_or(|text| text.trim().is_empty())
            && note
                .get("content")
                .and_then(Value::as_str)
                .is_none_or(|text| text.trim().is_empty());
        let cw_empty = note
            .get("cw")
            .and_then(Value::as_str)
            .is_none_or(|cw| cw.trim().is_empty());
        let files_empty = note
            .get("files")
            .and_then(Value::as_array)
            .is_none_or(Vec::is_empty);
        let renote_id = note
            .get("renoteId")
            .and_then(Value::as_str)
            .filter(|id| !id.is_empty());
        let is_pure_renote = renote_id.is_some() && text_empty && cw_empty && files_empty;
        if is_pure_renote {
            if store_misskey_renote(
                state,
                account,
                note,
                renote_id,
                origin,
                &host,
                &uri,
                signer,
                budget,
                &emoji_budget,
                fetches,
            )
            .await?
            {
                new_statuses += 1;
            }
            continue;
        }
        let parent = crate::backfill::misskey_reply_parent_uri(note, origin);
        let Some(mut document) =
            crate::backfill::misskey_note_document(note, origin, parent.as_deref())
        else {
            continue;
        };
        if !host.is_empty() {
            crate::backfill::resolve_missing_local_emojis(
                state,
                origin,
                &host,
                &mut document,
                signer,
                &emoji_budget,
            )
            .await;
        }
        let stored = if skip_existing {
            store_fresh_note(state, account, &document, signer, budget, fetches).await?
        } else {
            store_note(state, account, &document, signer, budget, fetches).await?
        };
        if let Some(row) = stored {
            record_misskey_counts(state, &row.id, note).await;
            new_statuses += 1;
        } else if !skip_existing {
            if let Ok(Some(row)) = statuses::by_uri(state.store().pool(), &uri).await {
                record_misskey_counts(state, &row.id, note).await;
            }
        }
    }
    Ok(new_statuses)
}

/// Stores one pure Misskey renote as a boost wrapper, returning whether a new row was
/// created. The boosted note is stored from the embedded `renote` object when present so
/// polling one page does not turn into an object crawl.
#[allow(clippy::too_many_arguments)]
async fn store_misskey_renote(
    state: &AppState,
    account: &AccountRow,
    note: &Value,
    renote_id: Option<&str>,
    origin: &str,
    host: &str,
    uri: &str,
    signer: Option<&Signer>,
    budget: &Budget,
    emoji_budget: &Budget,
    fetches: &mut Fetches,
) -> ApiResult<bool> {
    let expanded = note.get("renote").filter(|renote| renote.is_object());
    let target = expanded
        .and_then(|renote| crate::backfill::misskey_note_uri(renote, origin))
        .or_else(|| {
            renote_id.and_then(|id| {
                if id.starts_with("http://") || id.starts_with("https://") {
                    Some(id.to_owned())
                } else {
                    crate::backfill::misskey_note_uri_for_id(id, origin)
                }
            })
        });
    let Some(target) = target else {
        return Ok(false);
    };
    let mut embedded = expanded.and_then(|renote| {
        let parent = crate::backfill::misskey_reply_parent_uri(renote, origin);
        crate::backfill::misskey_note_document(renote, origin, parent.as_deref())
    });
    if let Some(document) = embedded.as_mut() {
        if !host.is_empty() {
            crate::backfill::resolve_missing_local_emojis(
                state,
                origin,
                host,
                document,
                signer,
                emoji_budget,
            )
            .await;
        }
    }
    let published = note.get("createdAt").and_then(Value::as_str);
    let boost = BoostParts {
        activity_id: Some(uri),
        target: &target,
        embedded: embedded.as_ref(),
        published,
    };
    let wrapper = store_boost(state, account, boost, signer, budget, fetches).await?;
    if let Some(document) = embedded.as_ref() {
        let emojis = crate::activitypub::status_emojis_from_document(document);
        if !emojis.is_empty() {
            if let Ok(Some(row)) = statuses::by_uri(state.store().pool(), &target).await {
                crate::backfill::merge_status_emojis(state, &row.id, &row.account_id, &emojis)
                    .await;
            }
        }
    }
    if let Some(row) = wrapper {
        if let Some(expanded) = expanded {
            record_misskey_counts(state, &row.id, expanded).await;
        }
        return Ok(true);
    }
    if let Some(expanded) = expanded {
        if let Ok(Some(row)) = statuses::by_uri(state.store().pool(), &target).await {
            record_misskey_counts(state, &row.id, expanded).await;
        }
    }
    Ok(false)
}

async fn record_misskey_counts(state: &AppState, status_id: &str, note: &Value) {
    let counts = crate::remote_counts::misskey_note_counts(note);
    if counts.is_empty() {
        return;
    }
    if let Err(error) =
        nodus_server_store::remote_counts::save(state.store().pool(), status_id, &counts).await
    {
        tracing::debug!(status = %status_id, %error, "could not record Misskey inline counts");
    }
}

/// The actor a fetched note is attributed to, when it names one.
fn attributed_to(document: &Value) -> Option<&str> {
    match document.get("attributedTo")? {
        Value::String(uri) => Some(uri.as_str()),
        object => object.get("id").and_then(Value::as_str),
    }
}

#[cfg(test)]
mod reconcile_tests {
    use super::*;

    #[test]
    fn reconcile_window_respects_first_page_grace_and_non_first_bounds() {
        let now = DateTime::parse_from_rfc3339("2026-12-29T12:00:00Z")
            .expect("now")
            .with_timezone(&Utc);
        let t_old = DateTime::parse_from_rfc3339("2026-12-29T11:00:00Z")
            .expect("old")
            .with_timezone(&Utc);
        let t_recent = DateTime::parse_from_rfc3339("2026-12-29T11:59:30Z")
            .expect("recent")
            .with_timezone(&Utc);
        let t_mid = DateTime::parse_from_rfc3339("2026-12-29T11:30:00Z")
            .expect("mid")
            .with_timezone(&Utc);

        assert_eq!(
            reconcile_window(true, 1, Some(t_old), Some(t_old), now),
            Some((t_old, now - chrono::Duration::seconds(60)))
        );
        assert_eq!(
            reconcile_window(true, 1, Some(t_recent), Some(t_recent), now),
            None,
            "first page note inside the 60s grace must not reconcile"
        );
        assert_eq!(reconcile_window(true, 0, None, None, now), None);
        assert_eq!(
            reconcile_window(false, 1, Some(t_old), Some(t_old), now),
            None,
            "non-first page needs at least 2 dated notes"
        );
        assert_eq!(
            reconcile_window(false, 2, Some(t_old), Some(t_old), now),
            None,
            "identical timestamps yield an empty open window"
        );
        assert_eq!(
            reconcile_window(false, 2, Some(t_old), Some(t_mid), now),
            Some((t_old, t_mid))
        );
    }
}
