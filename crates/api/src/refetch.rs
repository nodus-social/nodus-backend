//! On-demand re-federation of soft-deleted remote status links.
//!
//! Production prune soft-deletes old unreferenced remote status rows while keeping their
//! ids and canonical URIs. A reader opening such a link otherwise gets a 404 forever even
//! though the origin still serves the post. Reading the link asks the origin once inside a
//! bounded budget, re-ingests the note, and clears the tombstone; a dead link or a peer
//! that does not answer leaves the row deleted and records a per-status cooldown so every
//! retry of the URL does not ask the peer again.

use std::collections::HashSet;
use std::time::Duration as StdDuration;

use serde_json::Value;

use nodus_server_store::accounts::{self, AccountRow};
use nodus_server_store::status_refetch;
use nodus_server_store::statuses::{self, StatusRow, StatusTombstone};

use crate::backfill::{self, Budget};
use crate::error::{ApiError, ApiResult};
use crate::remote::{self, Signer};
use crate::remote_counts::MisskeyNoteTarget;
use crate::state::AppState;

/// The whole resurrect attempt must finish inside this window, including the origin read.
const REFETCH_BUDGET: StdDuration = StdDuration::from_secs(5);
/// How many nested boost wrappers one focal link may resolve before refusing the chain.
const MAX_BOOST_CHAIN: usize = 8;
/// The path Misskey answers a single-note lookup on.
const MISSKEY_SHOW_NOTE_PATH: &str = "/api/notes/show";

/// The live status a direct read should serve, resurrecting a pruned remote row on demand.
///
/// A live row answers the ordinary visibility gate immediately. A live miss looks up the
/// retained tombstone: local rows and disallowed peers stay 404, while a remote row whose
/// refetch cooldown allows an attempt is restored before the same visibility gate runs.
pub(crate) async fn visible_status(
    state: &AppState,
    viewer_id: Option<&str>,
    id: &str,
) -> ApiResult<StatusRow> {
    let pool = state.store().pool();
    let row = match statuses::by_id(pool, id).await? {
        Some(row) => Some(row),
        None => {
            if resurrect(state, viewer_id, id).await? {
                statuses::by_id(pool, id).await?
            } else {
                None
            }
        }
    };
    let Some(row) = row else {
        return Err(ApiError::not_found("Record not found"));
    };
    if crate::statuses::can_view_for_viewer(state, viewer_id, &row).await? {
        Ok(row)
    } else {
        Err(ApiError::not_found("Record not found"))
    }
}

/// One attempt to restore the deleted remote row `id`; `false` means it stays a 404.
async fn resurrect(state: &AppState, viewer_id: Option<&str>, id: &str) -> ApiResult<bool> {
    let pool = state.store().pool();
    let Some(tombstone) = statuses::by_id_including_deleted(pool, id).await? else {
        return Ok(false);
    };
    if tombstone.deleted_at.is_none() {
        return Ok(true);
    }
    if tombstone.local {
        return Ok(false);
    }
    let Some((root, chain)) = resolve_chain(pool, tombstone).await? else {
        return Ok(false);
    };
    let Some(account) = allowed_root_account(state, viewer_id, &root).await? else {
        return Ok(false);
    };
    if root.deleted_at.is_none() {
        // The original is still cached; only the boost wrapper was pruned. Restoring the
        // wrapper is local work and needs no remote read.
        return restore_wrapper_chain(pool, &chain).await;
    }
    let Some(uri) = root.uri.as_deref() else {
        record_failure(pool, &root.id, "the deleted status has no canonical URI").await;
        return Ok(false);
    };
    let Some(actor_uri) = account.uri.as_deref() else {
        record_failure(pool, &root.id, "the deleted status has no remote actor").await;
        return Ok(false);
    };
    if !crate::activitypub::same_origin(uri, actor_uri) {
        record_failure(
            pool,
            &root.id,
            "the deleted status does not belong to its stored actor",
        )
        .await;
        return Ok(false);
    }
    if !status_refetch::due(pool, &root.id).await? {
        return Ok(false);
    }
    let budget = Budget::start(REFETCH_BUDGET);
    let gate = state
        .remote_budget()
        .single_flight(&format!("status-refetch:{}", root.id));
    let Some(left) = budget.left() else {
        return Ok(false);
    };
    let Ok(_flight) = tokio::time::timeout(left, gate.lock_owned()).await else {
        return Ok(false);
    };
    // Another request may have restored the row or recorded a failure while this one
    // waited for the gate; re-read before spending any outbound budget.
    let Some(current_root) = statuses::by_id_including_deleted(pool, &root.id).await? else {
        return Ok(false);
    };
    if current_root.deleted_at.is_none() {
        return restore_wrapper_chain(pool, &chain).await;
    }
    if !status_refetch::due(pool, &root.id).await? {
        return Ok(false);
    }
    let signer = backfill::signer(state).await;
    let outcome = fetch_note(state, uri, signer.as_ref(), &budget).await;
    match outcome {
        NoteOutcome::Found(source) => {
            apply_found(
                state,
                &root,
                &chain,
                &account,
                source,
                signer.as_ref(),
                &budget,
            )
            .await
        }
        NoteOutcome::PureRenote(renote) => {
            apply_pure_renote(state, &root, &chain, &renote.target_uri).await
        }
        NoteOutcome::Gone => {
            record_failure(pool, &root.id, "the post origin reported it gone").await;
            Ok(false)
        }
        NoteOutcome::Unavailable => {
            record_failure(pool, &root.id, "the post document could not be fetched").await;
            Ok(false)
        }
        NoteOutcome::Refused => Ok(false),
    }
}

/// Resolves a focal status to the note that owns its canonical document.
///
/// A boost wrapper carries no content of its own: the focal chain is walked through
/// `reblog_of_id` until a status with no boost target is reached, collecting the wrappers
/// in focal-to-original order so restoring the chain can go original-first.
async fn resolve_chain(
    pool: &sqlx::PgPool,
    focal: StatusTombstone,
) -> Result<Option<(StatusTombstone, Vec<StatusTombstone>)>, sqlx::Error> {
    let mut chain = Vec::new();
    let mut current = focal;
    let mut seen = HashSet::new();
    loop {
        if !seen.insert(current.id.clone()) || seen.len() > MAX_BOOST_CHAIN {
            return Ok(None);
        }
        if current.local {
            return Ok(None);
        }
        if let Some(original_id) = current.reblog_of_id.clone() {
            chain.push(current);
            let Some(original) = statuses::by_id_including_deleted(pool, &original_id).await?
            else {
                return Ok(None);
            };
            current = original;
        } else {
            return Ok(Some((current, chain)));
        }
    }
}

/// The root author row, when the peer is not paused, blocked, suspended or deleted.
async fn allowed_root_account(
    state: &AppState,
    viewer_id: Option<&str>,
    root: &StatusTombstone,
) -> ApiResult<Option<AccountRow>> {
    let pool = state.store().pool();
    let Some(account) = state.store().account(&root.account_id).await? else {
        return Ok(None);
    };
    if account.local || account.deleted_at.is_some() || account.suspended_at.is_some() {
        return Ok(None);
    }
    let Some(domain) = account.domain.as_deref() else {
        return Ok(None);
    };
    let uri_host = root
        .uri
        .as_deref()
        .and_then(|uri| url::Url::parse(uri).ok())
        .and_then(|url| url.host_str().map(str::to_ascii_lowercase));
    if nodus_server_store::pauses::in_force(pool, domain).await? {
        return Ok(None);
    }
    if uri_host
        .as_deref()
        .is_some_and(|host| !host.eq_ignore_ascii_case(domain))
        && nodus_server_store::pauses::in_force(pool, uri_host.as_deref().unwrap_or_default())
            .await?
    {
        return Ok(None);
    }
    if nodus_server_store::moderation::blocked_domain(pool, domain)
        .await?
        .is_some()
    {
        return Ok(None);
    }
    if let Some(host) = uri_host.as_deref() {
        if !host.eq_ignore_ascii_case(domain)
            && nodus_server_store::moderation::blocked_domain(pool, host)
                .await?
                .is_some()
        {
            return Ok(None);
        }
    }
    if accounts::remote_account_blocked(pool, &root.account_id, viewer_id).await? {
        return Ok(None);
    }
    Ok(Some(account))
}

/// Restores the deleted wrappers of a chain whose original is already live.
async fn restore_wrapper_chain(pool: &sqlx::PgPool, chain: &[StatusTombstone]) -> ApiResult<bool> {
    for wrapper in chain.iter().rev() {
        if statuses::restore_deleted(pool, &wrapper.id)
            .await?
            .is_none()
        {
            return Ok(false);
        }
    }
    Ok(true)
}

/// Re-ingests a fetched note into the still-deleted row and then clears its tombstone.
///
/// The row stays deleted while ingest runs: `upsert_remote_with_details` and the reference
/// and media stores operate on the retained row without requiring it live, so a failed
/// ingest leaves the link a 404 rather than exposing a half-restored status. Only after
/// ingest succeeds are the originals and wrappers restored, inner to outer.
#[allow(clippy::too_many_arguments)]
async fn apply_found(
    state: &AppState,
    root: &StatusTombstone,
    chain: &[StatusTombstone],
    account: &AccountRow,
    source: NoteSource,
    signer: Option<&Signer>,
    budget: &Budget,
) -> ApiResult<bool> {
    let pool = state.store().pool();
    let Some(root_uri) = root.uri.as_deref() else {
        return Ok(false);
    };
    let Some(document_id) = source.document.get("id").and_then(Value::as_str) else {
        record_failure(pool, &root.id, "the fetched note has no canonical id").await;
        return Ok(false);
    };
    if document_id != root_uri {
        record_failure(
            pool,
            &root.id,
            "the fetched note does not match the stored status",
        )
        .await;
        return Ok(false);
    }
    let Some(actor_uri) = account.uri.as_deref() else {
        record_failure(
            pool,
            &root.id,
            "the fetched note author does not match the stored status",
        )
        .await;
        return Ok(false);
    };
    if !crate::activitypub::same_origin(root_uri, actor_uri)
        || attributed_to(&source.document).is_some_and(|author| author != actor_uri)
    {
        record_failure(
            pool,
            &root.id,
            "the fetched note author does not match the stored status",
        )
        .await;
        return Ok(false);
    }
    let quote_fetch = crate::quote::QuoteFetch::Follow { signer, budget };
    if let Err(error) = crate::activitypub::ingest_note_backfill(
        state,
        account,
        &source.document,
        Some(&root.id),
        quote_fetch,
    )
    .await
    {
        tracing::debug!(
            status = %root.id,
            message = error.message(),
            "could not re-ingest a soft-deleted status"
        );
        record_failure(pool, &root.id, error.message()).await;
        return Ok(false);
    }
    let Some(restored) = statuses::restore_deleted(pool, &root.id).await? else {
        record_failure(pool, &root.id, "the stored status could not be restored").await;
        return Ok(false);
    };
    if !restore_wrapper_chain(pool, chain).await? {
        record_failure(pool, &root.id, "a boost wrapper could not be restored").await;
        return Ok(false);
    }
    let counts = source.misskey_note.as_ref().map_or_else(
        || crate::remote_counts::inline_counts(&source.document),
        crate::remote_counts::misskey_note_counts,
    );
    // Stamping the counts read keeps the immediate status DTO read from asking the origin
    // a second time for counters the refetch just fetched.
    if let Err(error) = nodus_server_store::remote_counts::save(pool, &root.id, &counts).await {
        tracing::warn!(status = %root.id, %error, "could not stamp restored status counts");
    }
    crate::link_preview::schedule_for_row(state, &restored);
    if let Err(error) = status_refetch::mark_success(pool, &root.id).await {
        tracing::warn!(status = %root.id, %error, "could not record status refetch success");
    }
    Ok(true)
}

/// Handles a Misskey pure renote whose row was stored without its boost relation.
async fn apply_pure_renote(
    state: &AppState,
    root: &StatusTombstone,
    chain: &[StatusTombstone],
    target_uri: &str,
) -> ApiResult<bool> {
    let pool = state.store().pool();
    let Some(target) = statuses::by_uri_including_deleted(pool, target_uri).await? else {
        record_failure(pool, &root.id, "the renote target is not stored").await;
        return Ok(false);
    };
    if target.deleted_at.is_some() {
        record_failure(pool, &root.id, "the renote target is still deleted").await;
        return Ok(false);
    }
    if !statuses::attach_boost_original(pool, &root.id, &target.id).await? {
        record_failure(pool, &root.id, "the renote relation could not be stored").await;
        return Ok(false);
    }
    if statuses::restore_deleted(pool, &root.id).await?.is_none() {
        record_failure(pool, &root.id, "the renote wrapper could not be restored").await;
        return Ok(false);
    }
    if !restore_wrapper_chain(pool, chain).await? {
        record_failure(pool, &root.id, "a boost wrapper could not be restored").await;
        return Ok(false);
    }
    if let Err(error) = status_refetch::mark_success(pool, &root.id).await {
        tracing::warn!(status = %root.id, %error, "could not record status refetch success");
    }
    Ok(true)
}

/// Records a failed attempt against the fetched root status so dead links back off.
async fn record_failure(pool: &sqlx::PgPool, status_id: &str, reason: &str) {
    if let Err(error) = status_refetch::mark_failed(pool, status_id, reason).await {
        tracing::warn!(status = %status_id, %error, "could not record status refetch failure");
    }
}

fn attributed_to(document: &Value) -> Option<&str> {
    match document.get("attributedTo")? {
        Value::String(uri) => Some(uri.as_str()),
        object @ Value::Object(_) => object.get("id").and_then(Value::as_str),
        _ => None,
    }
}

/// A fetched note ready for ingest.
struct NoteSource {
    document: Value,
    /// Raw Misskey API payload when the document was mapped from it.
    misskey_note: Option<Value>,
}

/// A Misskey pure renote with no body of its own, naming the note it renotes.
struct PureRenote {
    target_uri: String,
}

enum NoteOutcome {
    Found(NoteSource),
    PureRenote(PureRenote),
    Gone,
    Unavailable,
    Refused,
}

enum MisskeyApiFetch {
    Found(Value),
    Failed,
    Refused,
}

enum DocumentFetch {
    Found(Value),
    Gone,
    Unavailable,
    Refused,
}

/// Reads the canonical note for `uri`, preferring Misskey's JSON API for `/notes/{id}`.
async fn fetch_note(
    state: &AppState,
    uri: &str,
    signer: Option<&Signer>,
    budget: &Budget,
) -> NoteOutcome {
    #[cfg(test)]
    if let Some(outcome) = test_hook::fetch(state, uri, signer, budget).await {
        return outcome;
    }
    fetch_note_live(state, uri, signer, budget).await
}

async fn fetch_note_live(
    state: &AppState,
    uri: &str,
    signer: Option<&Signer>,
    budget: &Budget,
) -> NoteOutcome {
    let Ok(url) = crate::activitypub::validate_remote_url(uri) else {
        return NoteOutcome::Unavailable;
    };
    let Some(host) = url.host_str().map(str::to_ascii_lowercase) else {
        return NoteOutcome::Unavailable;
    };
    if let Some(target) = crate::remote_counts::misskey_note_target(uri) {
        match fetch_misskey_note(state, &target, signer, budget).await {
            MisskeyApiFetch::Found(note) => {
                return map_misskey_note(state, &note, &target, signer, budget).await;
            }
            MisskeyApiFetch::Refused => return NoteOutcome::Refused,
            MisskeyApiFetch::Failed => {}
        }
    }
    match fetch_ap_document(state, &url, &host, signer, budget).await {
        DocumentFetch::Found(document) => NoteOutcome::Found(NoteSource {
            document,
            misskey_note: None,
        }),
        DocumentFetch::Gone => NoteOutcome::Gone,
        DocumentFetch::Unavailable => NoteOutcome::Unavailable,
        DocumentFetch::Refused => NoteOutcome::Refused,
    }
}

/// Maps one Misskey `notes/show` answer to the ingest document, or a pure renote target.
async fn map_misskey_note(
    state: &AppState,
    note: &Value,
    target: &MisskeyNoteTarget,
    signer: Option<&Signer>,
    budget: &Budget,
) -> NoteOutcome {
    if let Some(target_uri) = pure_renote_target(note, &target.origin) {
        return NoteOutcome::PureRenote(PureRenote { target_uri });
    }
    let parent = crate::backfill::misskey_reply_parent_uri(note, &target.origin);
    let Some(mut document) =
        crate::backfill::misskey_note_document(note, &target.origin, parent.as_deref())
    else {
        return NoteOutcome::Unavailable;
    };
    crate::backfill::resolve_missing_local_emojis(
        state,
        &target.origin,
        &target.host,
        &mut document,
        signer,
        budget,
    )
    .await;
    NoteOutcome::Found(NoteSource {
        document,
        misskey_note: Some(note.clone()),
    })
}

/// Whether a Misskey API note is a pure renote (no text, content warning or files).
fn is_pure_renote(note: &Value) -> bool {
    let renote_id = note
        .get("renoteId")
        .and_then(Value::as_str)
        .is_some_and(|id| !id.is_empty());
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
    renote_id && text_empty && cw_empty && files_empty
}

/// The canonical URI a pure Misskey renote points at, when it can be constructed.
fn pure_renote_target(note: &Value, origin: &str) -> Option<String> {
    if !is_pure_renote(note) {
        return None;
    }
    if let Some(expanded) = note.get("renote").filter(|value| value.is_object()) {
        if let Some(uri) = crate::backfill::misskey_note_uri(expanded, origin) {
            return Some(uri);
        }
    }
    let id = note.get("renoteId").and_then(Value::as_str)?;
    if id.starts_with("http://") || id.starts_with("https://") {
        return Some(id.to_owned());
    }
    crate::backfill::misskey_note_uri_for_id(id, origin)
}

/// One signed Misskey `notes/show` JSON POST inside the refetch budget.
async fn fetch_misskey_note(
    state: &AppState,
    target: &MisskeyNoteTarget,
    signer: Option<&Signer>,
    budget: &Budget,
) -> MisskeyApiFetch {
    let Ok(url) = url::Url::parse(&format!("{}{}", target.origin, MISSKEY_SHOW_NOTE_PATH)) else {
        return MisskeyApiFetch::Failed;
    };
    if crate::activitypub::validate_remote_url(url.as_str()).is_err() {
        return MisskeyApiFetch::Failed;
    }
    let Some(left) = budget.left() else {
        budget.refuse();
        return MisskeyApiFetch::Refused;
    };
    let Some(_permit) = state.remote_budget().acquire_wait(&target.host, left).await else {
        budget.refuse();
        return MisskeyApiFetch::Refused;
    };
    let Some(left) = budget.left() else {
        budget.refuse();
        return MisskeyApiFetch::Refused;
    };
    let client = match tokio::time::timeout(left, remote::client_for(&url)).await {
        Ok(Ok(client)) => client,
        Ok(Err(_)) => return MisskeyApiFetch::Failed,
        Err(_) => {
            budget.refuse();
            return MisskeyApiFetch::Refused;
        }
    };
    let body = serde_json::json!({ "noteId": target.note_id }).to_string();
    let mut request = client
        .post(url.as_str())
        .header(reqwest::header::ACCEPT, "application/json")
        .header(reqwest::header::CONTENT_TYPE, "application/json");
    if let Some(signer) = signer {
        if let Some(headers) = remote::sign_request(
            signer,
            "POST",
            MISSKEY_SHOW_NOTE_PATH,
            &target.host,
            body.as_bytes(),
        ) {
            for (name, value) in headers.pairs() {
                request = request.header(name, value);
            }
        }
    }
    let Some(left) = budget.left() else {
        budget.refuse();
        return MisskeyApiFetch::Refused;
    };
    let response = match tokio::time::timeout(left, request.body(body).send()).await {
        Ok(Ok(response)) => response,
        Ok(Err(_)) => return MisskeyApiFetch::Failed,
        Err(_) => {
            budget.refuse();
            return MisskeyApiFetch::Refused;
        }
    };
    if !response.status().is_success() {
        return MisskeyApiFetch::Failed;
    }
    let Some(left) = budget.left() else {
        budget.refuse();
        return MisskeyApiFetch::Refused;
    };
    match tokio::time::timeout(left, response.json::<Value>()).await {
        Ok(Ok(value)) if value.is_object() => MisskeyApiFetch::Found(value),
        Ok(Ok(_) | Err(_)) => MisskeyApiFetch::Failed,
        Err(_) => {
            budget.refuse();
            MisskeyApiFetch::Refused
        }
    }
}

/// One signed ActivityPub GET through the outbound budget guard.
async fn fetch_ap_document(
    state: &AppState,
    url: &url::Url,
    host: &str,
    signer: Option<&Signer>,
    budget: &Budget,
) -> DocumentFetch {
    let Some(left) = budget.left() else {
        budget.refuse();
        return DocumentFetch::Refused;
    };
    let Some(_permit) = state.remote_budget().acquire_wait(host, left).await else {
        budget.refuse();
        return DocumentFetch::Refused;
    };
    let Some(left) = budget.left() else {
        budget.refuse();
        return DocumentFetch::Refused;
    };
    let client = match tokio::time::timeout(left, remote::client_for(url)).await {
        Ok(Ok(client)) => client,
        Ok(Err(_)) => return DocumentFetch::Unavailable,
        Err(_) => {
            budget.refuse();
            return DocumentFetch::Refused;
        }
    };
    let mut request = client
        .get(url.as_str())
        .header(reqwest::header::ACCEPT, backfill::DOCUMENT_ACCEPT);
    if let Some(signer) = signer {
        let path = url.query().map_or_else(
            || url.path().to_owned(),
            |query| format!("{}?{query}", url.path()),
        );
        if let Some(headers) = remote::sign_request(signer, "GET", &path, host, b"") {
            for (name, value) in headers.pairs() {
                request = request.header(name, value);
            }
        }
    }
    let Some(left) = budget.left() else {
        budget.refuse();
        return DocumentFetch::Refused;
    };
    let response = match tokio::time::timeout(left, request.send()).await {
        Ok(Ok(response)) => response,
        Ok(Err(_)) => return DocumentFetch::Unavailable,
        Err(_) => {
            budget.refuse();
            return DocumentFetch::Refused;
        }
    };
    let status = response.status();
    if status == reqwest::StatusCode::NOT_FOUND || status == reqwest::StatusCode::GONE {
        return DocumentFetch::Gone;
    }
    if !status.is_success() {
        return DocumentFetch::Unavailable;
    }
    let Some(left) = budget.left() else {
        budget.refuse();
        return DocumentFetch::Refused;
    };
    match tokio::time::timeout(left, response.json::<Value>()).await {
        Ok(Ok(document)) if remote::is_tombstone_document(&document) => DocumentFetch::Gone,
        Ok(Ok(document)) => DocumentFetch::Found(document),
        Ok(Err(_)) => DocumentFetch::Unavailable,
        Err(_) => {
            budget.refuse();
            DocumentFetch::Refused
        }
    }
}

/// A deterministic fetch seam for unit tests: responses are keyed by canonical URI and
/// count every attempt that actually reaches the fetcher.
#[cfg(test)]
mod test_hook {
    use std::collections::HashMap;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::{Arc, Mutex, OnceLock, PoisonError};

    use serde_json::Value;

    use super::{map_misskey_note, NoteOutcome, NoteSource};
    use crate::backfill::Budget;
    use crate::remote::{self, Signer};
    use crate::state::AppState;

    #[derive(Clone)]
    pub(super) enum TestFetchResponse {
        ActivityPub(Value),
        Misskey(Value),
        Gone,
        Unavailable,
    }

    struct Entry {
        response: TestFetchResponse,
        calls: Arc<AtomicUsize>,
    }

    static RESPONSES: OnceLock<Mutex<HashMap<String, Entry>>> = OnceLock::new();

    pub(super) fn install(uri: &str, response: TestFetchResponse) -> Arc<AtomicUsize> {
        let calls = Arc::new(AtomicUsize::new(0));
        let mut map = RESPONSES
            .get_or_init(|| Mutex::new(HashMap::new()))
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        map.insert(
            uri.to_owned(),
            Entry {
                response,
                calls: Arc::clone(&calls),
            },
        );
        calls
    }

    fn take(uri: &str) -> Option<TestFetchResponse> {
        let map = RESPONSES
            .get_or_init(|| Mutex::new(HashMap::new()))
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let entry = map.get(uri)?;
        entry.calls.fetch_add(1, Ordering::SeqCst);
        Some(entry.response.clone())
    }

    pub(super) async fn fetch(
        state: &AppState,
        uri: &str,
        signer: Option<&Signer>,
        budget: &Budget,
    ) -> Option<NoteOutcome> {
        let response = take(uri)?;
        Some(match response {
            TestFetchResponse::Gone => NoteOutcome::Gone,
            TestFetchResponse::Unavailable => NoteOutcome::Unavailable,
            TestFetchResponse::ActivityPub(document) => {
                if remote::is_tombstone_document(&document) {
                    NoteOutcome::Gone
                } else {
                    NoteOutcome::Found(NoteSource {
                        document,
                        misskey_note: None,
                    })
                }
            }
            TestFetchResponse::Misskey(note) => {
                let Some(target) = crate::remote_counts::misskey_note_target(uri) else {
                    return Some(NoteOutcome::Unavailable);
                };
                map_misskey_note(state, &note, &target, signer, budget).await
            }
        })
    }
}

#[cfg(test)]
mod tests;
