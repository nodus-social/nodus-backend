//! Misskey's public `notes/*` API fallback for the thread backfill.
//!
//! Misskey note documents on the `ActivityPub` side omit `replies` (and are served
//! without the collection URL), so the generic feed for replies cannot see them. The same
//! instance answers `POST /api/notes/children` and `POST /api/notes/conversation` without
//! a credential for public notes. Children are first read as canonical `ActivityPub`
//! notes so the ordinary ingest path stores media, emoji, tags and polls; if that note
//! endpoint fails, the API note is mapped to the minimal `Note` shape so the text still
//! appears. Ancestors use `notes/show` plus `notes/conversation` only when the focal
//! `ActivityPub` document itself could not be read.

pub(super) mod parse;

use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::{LazyLock, Mutex};
use std::time::{Duration, Instant};

use serde_json::Value;

use nodus_server_store::statuses;

use self::parse::{children_notes, note_document, note_route, note_uri};
use super::parse as ap_parse;
use super::{Crawl, ReplyTask, MAX_ANCESTOR_DEPTH, MAX_REPLIES, MAX_REPLY_DEPTH};
use crate::backfill::{published_id, Budget};
use crate::remote::Signer;
use crate::state::AppState;

const CHILDREN_PATH: &str = "/api/notes/children";
const CONVERSATION_PATH: &str = "/api/notes/conversation";
const SHOW_PATH: &str = "/api/notes/show";
const EMOJI_PATH: &str = "/api/emoji";
/// One level per call: recursion is ours so every child's parent is the note that named it.
const CHILDREN_DEPTH: u32 = 1;
/// Misskey accepts larger limits, but one reply request should stay a modest batch.
const CHILDREN_LIMIT_MAX: usize = 50;
/// Maximum uncached `/api/emoji` lookups per note.
const MAX_EMOJI_LOOKUPS_PER_NOTE: usize = 16;
/// Maximum cached `(host, shortcode)` emoji lookup entries.
const EMOJI_CACHE_CAP: usize = 2048;
/// How long resolved emoji URLs remain cached.
const EMOJI_CACHE_TTL: Duration = Duration::from_secs(60 * 60);
/// How long negative emoji lookups remain cached.
const EMOJI_CACHE_NEG_TTL: Duration = Duration::from_secs(10 * 60);

type EmojiCacheKey = (String, String);
type EmojiCacheEntry = (Option<String>, Instant);

enum EmojiLookup {
    Hit(String),
    Miss,
    Transient,
}

static EMOJI_CACHE: LazyLock<Mutex<HashMap<EmojiCacheKey, EmojiCacheEntry>>> =
    LazyLock::new(|| Mutex::new(HashMap::new()));

/// Extracts unique `:shortcode:` tokens (`[A-Za-z0-9_+-]+`, no `@`) from `document`'s
/// `content` and `summary` that are missing from `document["emojis"]` (and `tag` emojis).
pub(crate) fn missing_emoji_shortcodes(document: &Value) -> Vec<String> {
    let mut existing: HashSet<String> = HashSet::new();
    if let Some(map) = document.get("emojis").and_then(Value::as_object) {
        for key in map.keys() {
            existing.insert(key.trim_matches(':').to_owned());
        }
    }
    if let Some(tags) = document.get("tag").and_then(Value::as_array) {
        for tag in tags {
            if tag.get("type").and_then(Value::as_str) == Some("Emoji") {
                if let Some(name) = tag.get("name").and_then(Value::as_str) {
                    existing.insert(name.trim_matches(':').to_owned());
                }
            }
        }
    }

    let mut missing = Vec::new();
    let mut seen = HashSet::new();
    for field in ["content", "summary"] {
        let Some(text) = document.get(field).and_then(Value::as_str) else {
            continue;
        };
        let bytes = text.as_bytes();
        let mut i = 0usize;
        let mut in_tag = false;
        while i < bytes.len() {
            match bytes[i] {
                b'<' => {
                    in_tag = true;
                    i += 1;
                }
                b'>' => {
                    in_tag = false;
                    i += 1;
                }
                b':' if !in_tag => {
                    let start = i + 1;
                    let mut end = start;
                    while end < bytes.len() && is_shortcode_byte(bytes[end]) {
                        end += 1;
                    }
                    if end > start
                        && end - start <= 64
                        && end < bytes.len()
                        && bytes[end] == b':'
                        && !is_timestamp_colon(bytes, i, start, end)
                    {
                        let code = &text[start..end];
                        if !existing.contains(code) && seen.insert(code.to_owned()) {
                            missing.push(code.to_owned());
                        }
                        i = end + 1;
                    } else {
                        i += 1;
                    }
                }
                _ => i += 1,
            }
        }
    }
    missing
}

fn is_shortcode_byte(byte: u8) -> bool {
    byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'+' | b'-')
}

fn is_timestamp_colon(bytes: &[u8], open: usize, start: usize, end: usize) -> bool {
    let all_digits = bytes[start..end].iter().all(u8::is_ascii_digit);
    let prev_digit = open > 0 && bytes[open - 1].is_ascii_digit();
    let next_digit = end + 1 < bytes.len() && bytes[end + 1].is_ascii_digit();
    all_digits && (prev_digit || next_digit)
}

fn emoji_cache_get(host: &str, shortcode: &str) -> EmojiLookup {
    let key = (host.to_ascii_lowercase(), shortcode.to_owned());
    let Ok(mut guard) = EMOJI_CACHE.lock() else {
        return EmojiLookup::Transient;
    };
    let Some((url, expires_at)) = guard.get(&key).cloned() else {
        return EmojiLookup::Transient;
    };
    if Instant::now() < expires_at {
        url.map_or(EmojiLookup::Miss, EmojiLookup::Hit)
    } else {
        guard.remove(&key);
        EmojiLookup::Transient
    }
}

fn emoji_cache_set(host: &str, shortcode: &str, url: Option<String>) {
    if let Ok(mut guard) = EMOJI_CACHE.lock() {
        let now = Instant::now();
        if guard.len() >= EMOJI_CACHE_CAP {
            guard.retain(|_, (_, expires_at)| *expires_at > now);
            if guard.len() >= EMOJI_CACHE_CAP {
                if let Some(evict) = guard.keys().next().cloned() {
                    guard.remove(&evict);
                }
            }
        }
        let ttl = if url.is_some() {
            EMOJI_CACHE_TTL
        } else {
            EMOJI_CACHE_NEG_TTL
        };
        guard.insert(
            (host.to_ascii_lowercase(), shortcode.to_owned()),
            (url, now + ttl),
        );
    }
}

/// Records a resolved local emoji URL in the shared cache so later notes on the same
/// host do not each spend an outbound request for the same shortcode.
pub(crate) fn remember_local_emoji(host: &str, shortcode: &str, url: &str) {
    emoji_cache_set(host, shortcode, Some(url.to_owned()));
}

/// Resolves missing local custom `:shortcode:` emojis via `POST {origin}/api/emoji`,
/// bounded and cached per `(host, shortcode)`, and merges them into `document["emojis"]`.
pub(crate) async fn resolve_missing_local_emojis(
    state: &AppState,
    origin: &str,
    host: &str,
    document: &mut Value,
    signer: Option<&Signer>,
    budget: &Budget,
) {
    let missing = missing_emoji_shortcodes(document);
    if missing.is_empty() {
        return;
    }
    let mut resolved = Vec::new();
    let mut lookups = 0usize;
    for code in missing {
        match emoji_cache_get(host, &code) {
            EmojiLookup::Hit(url) => {
                resolved.push((code, url));
                continue;
            }
            EmojiLookup::Miss => continue,
            EmojiLookup::Transient => {}
        }
        if lookups >= MAX_EMOJI_LOOKUPS_PER_NOTE || budget.left().is_none() {
            break;
        }
        lookups += 1;
        match fetch_local_emoji(state, origin, host, &code, signer, budget).await {
            EmojiLookup::Hit(url) => {
                emoji_cache_set(host, &code, Some(url.clone()));
                resolved.push((code, url));
            }
            EmojiLookup::Miss => emoji_cache_set(host, &code, None),
            EmojiLookup::Transient => {}
        }
    }
    if resolved.is_empty() {
        return;
    }
    if let Some(map) = document.as_object_mut() {
        let emojis = map
            .entry("emojis".to_owned())
            .or_insert_with(|| Value::Object(serde_json::Map::new()));
        if let Some(emojis_map) = emojis.as_object_mut() {
            for (code, url) in resolved {
                emojis_map.entry(code).or_insert(Value::String(url));
            }
        }
    }
}

/// Resolves one local custom `:shortcode:` emoji URL via cache or `POST {origin}/api/emoji`.
pub(crate) async fn resolve_local_emoji_url(
    state: &AppState,
    origin: &str,
    host: &str,
    shortcode: &str,
    signer: Option<&Signer>,
    budget: &Budget,
) -> Option<String> {
    match emoji_cache_get(host, shortcode) {
        EmojiLookup::Hit(url) => return Some(url),
        EmojiLookup::Miss => return None,
        EmojiLookup::Transient => {}
    }
    budget.left()?;
    match fetch_local_emoji(state, origin, host, shortcode, signer, budget).await {
        EmojiLookup::Hit(url) => {
            emoji_cache_set(host, shortcode, Some(url.clone()));
            Some(url)
        }
        EmojiLookup::Miss => {
            emoji_cache_set(host, shortcode, None);
            None
        }
        EmojiLookup::Transient => None,
    }
}

/// Looks up one local shortcode via `POST {origin}/api/emoji`.
async fn fetch_local_emoji(
    state: &AppState,
    origin: &str,
    host: &str,
    shortcode: &str,
    signer: Option<&Signer>,
    budget: &Budget,
) -> EmojiLookup {
    #[cfg(test)]
    if let Some(outcome) = test_hook::local_emoji(host, shortcode) {
        return outcome;
    }
    let Ok(url) = url::Url::parse(&format!("{origin}{EMOJI_PATH}")) else {
        return EmojiLookup::Transient;
    };
    if crate::backfill::fetchable_url(url.as_str()).is_none() {
        return EmojiLookup::Transient;
    }
    let Some(left) = budget.left() else {
        return EmojiLookup::Transient;
    };
    let Some(_permit) = state
        .remote_budget()
        .acquire_wait(host, left.min(Duration::from_secs(10)))
        .await
    else {
        budget.refuse();
        return EmojiLookup::Transient;
    };
    let client = match tokio::time::timeout(left, crate::remote::client_for(&url)).await {
        Ok(Ok(client)) => client,
        Ok(Err(_)) => return EmojiLookup::Transient,
        Err(_) => {
            budget.refuse();
            return EmojiLookup::Transient;
        }
    };
    let payload = serde_json::json!({ "name": shortcode }).to_string();
    let mut request = client
        .post(url.as_str())
        .header(reqwest::header::ACCEPT, "application/json")
        .header(reqwest::header::CONTENT_TYPE, "application/json");
    if let Some(signer) = signer {
        if let Some(headers) =
            crate::remote::sign_request(signer, "POST", EMOJI_PATH, host, payload.as_bytes())
        {
            for (name, value) in headers.pairs() {
                request = request.header(name, value);
            }
        }
    }
    let Some(left) = budget.left() else {
        return EmojiLookup::Transient;
    };
    let response = match tokio::time::timeout(left, request.body(payload).send()).await {
        Ok(Ok(response)) => response,
        Ok(Err(_)) => return EmojiLookup::Transient,
        Err(_) => {
            budget.refuse();
            return EmojiLookup::Transient;
        }
    };
    if response.status() == reqwest::StatusCode::NOT_FOUND {
        return EmojiLookup::Miss;
    }
    if !response.status().is_success() {
        return EmojiLookup::Transient;
    }
    let Some(left) = budget.left() else {
        return EmojiLookup::Transient;
    };
    let answer: Value = match tokio::time::timeout(left, response.json()).await {
        Ok(Ok(value)) => value,
        Ok(Err(_)) => return EmojiLookup::Miss,
        Err(_) => {
            budget.refuse();
            return EmojiLookup::Transient;
        }
    };
    answer
        .get("url")
        .and_then(Value::as_str)
        .and_then(crate::emoji::sanitize_url)
        .map_or(EmojiLookup::Miss, EmojiLookup::Hit)
}

/// Whether this task is Misskey-shaped: its URI or its document says so.
pub(super) fn is_misskey_note(document: &Value, uri: &str) -> bool {
    note_route(uri).is_some() || super::super::misskey::actor_is_misskey(document)
}

/// The same test when the `ActivityPub` document could not be fetched.
pub(super) fn is_misskey_task(document: Option<&Value>, uri: &str) -> bool {
    match document {
        Some(document) => is_misskey_note(document, uri),
        None => note_route(uri).is_some(),
    }
}

/// Reads direct children through Misskey and queues them for their own reply walk.
pub(super) async fn collect_children(
    crawl: &mut Crawl<'_>,
    parent_uri: &str,
    level: usize,
    queue: &mut VecDeque<ReplyTask>,
) {
    let Some((origin, parent_id)) = note_route(parent_uri) else {
        return;
    };
    let remaining = MAX_REPLIES.saturating_sub(crawl.replies);
    if remaining == 0 {
        crawl.truncate();
        return;
    }
    let limit = remaining.min(CHILDREN_LIMIT_MAX);
    let answer = children(crawl, &origin, &parent_id, limit).await;
    let Some(notes) = answer else {
        crawl.fetch_failed("the Misskey replies API did not answer");
        return;
    };
    let child_level = level + 1;
    for note in notes {
        if crawl.replies >= MAX_REPLIES {
            crawl.truncate();
            break;
        }
        if crawl.left().is_none() {
            break;
        }
        let Some(uri) = note_uri(&note, &origin) else {
            continue;
        };
        if !crawl.visit_note(&uri) {
            continue;
        }
        let fallback = note_document(&note, &origin, Some(parent_uri));
        let Some(document) = canonical_note(crawl, &origin, &uri, fallback, parent_uri).await
        else {
            continue;
        };
        if !super::replies::ingest_reply(crawl, &document, parent_uri, &uri).await {
            continue;
        }
        if child_level < MAX_REPLY_DEPTH {
            queue.push_back(ReplyTask {
                document: Some(document),
                uri,
                level: child_level,
            });
        }
    }
}

/// Fetches the canonical `ActivityPub` note, falling back to the API mapping on failure.
async fn canonical_note(
    crawl: &mut Crawl<'_>,
    origin: &str,
    uri: &str,
    fallback: Option<Value>,
    parent_uri: &str,
) -> Option<Value> {
    let fetched = match ap_parse::validated_url(uri) {
        Some(url) => crawl.fetch_json(&url).await,
        None => None,
    };
    if let Some(document) = fetched {
        if ap_parse::in_reply_to(&document) == Some(parent_uri)
            && ap_parse::attributed_to(&document).is_some()
        {
            return Some(document);
        }
    }
    let mut document = fallback?;
    if let Some(host) = url::Url::parse(origin)
        .ok()
        .and_then(|url| url.host_str().map(str::to_ascii_lowercase))
    {
        // The canonical AP fetch just failed; use cache hits and per-name API fallback
        // without spending another request on the same note URL.
        crate::backfill::fill_missing_local_emojis(
            crawl.state,
            origin,
            &host,
            None,
            &mut document,
            crawl.signer,
            crawl.budget,
        )
        .await;
    }
    Some(document)
}

/// Reads the ancestor chain through Misskey when the focal `ActivityPub` note failed.
pub(super) async fn store_ancestors(crawl: &mut Crawl<'_>, focal_uri: &str) {
    let Some((origin, focal_id)) = note_route(focal_uri) else {
        return;
    };
    let show = post_json(
        crawl,
        &origin,
        SHOW_PATH,
        &serde_json::json!({ "noteId": focal_id }),
    )
    .await;
    let Some(show) = show else {
        crawl.fetch_failed("the Misskey note API did not answer");
        return;
    };
    let Some(parent_id) = show
        .get("replyId")
        .and_then(Value::as_str)
        .map(str::to_owned)
    else {
        return;
    };
    let Ok(limit) = i64::try_from(MAX_ANCESTOR_DEPTH) else {
        return;
    };
    let conversation = post_json(
        crawl,
        &origin,
        CONVERSATION_PATH,
        &serde_json::json!({ "noteId": focal_id, "limit": limit }),
    )
    .await;
    let Some(conversation) = conversation else {
        crawl.fetch_failed("the Misskey conversation API did not answer");
        return;
    };
    let notes = children_notes(&conversation);
    let mut uri_by_id: HashMap<String, String> = HashMap::new();
    for note in &notes {
        if let (Some(id), Some(uri)) = (
            note.get("id").and_then(Value::as_str),
            note_uri(note, &origin),
        ) {
            uri_by_id.insert(id.to_owned(), uri);
        }
    }
    let mut documents = Vec::new();
    let mut next = Some(parent_id.clone());
    let mut depth = 0usize;
    while let Some(id) = next.take() {
        if depth >= MAX_ANCESTOR_DEPTH {
            break;
        }
        let Some(note) = notes
            .iter()
            .find(|note| note.get("id").and_then(Value::as_str) == Some(id.as_str()))
        else {
            break;
        };
        let parent_uri = note
            .get("replyId")
            .and_then(Value::as_str)
            .and_then(|parent| uri_by_id.get(parent))
            .map(String::as_str);
        let Some(mut document) = note_document(note, &origin, parent_uri) else {
            break;
        };
        if let Some(host) = url::Url::parse(&origin)
            .ok()
            .and_then(|url| url.host_str().map(str::to_ascii_lowercase))
        {
            resolve_missing_local_emojis(
                crawl.state,
                &origin,
                &host,
                &mut document,
                crawl.signer,
                crawl.budget,
            )
            .await;
        }
        documents.push(document);
        next = note
            .get("replyId")
            .and_then(Value::as_str)
            .map(str::to_owned);
        depth += 1;
    }
    for document in documents.iter().rev() {
        ingest_document(crawl, document).await;
    }
    if let Some(direct_parent) = uri_by_id.get(&parent_id) {
        super::link_parent(crawl, focal_uri, direct_parent).await;
    }
}

async fn ingest_document(crawl: &mut Crawl<'_>, document: &Value) {
    let Some(uri) = ap_parse::note_uri(document) else {
        return;
    };
    let pool = crawl.state.store().pool();
    match statuses::by_uri(pool, uri).await {
        Ok(Some(_)) => return,
        Ok(None) => {}
        Err(error) => {
            tracing::warn!(note = %uri, %error, "could not read a stored ancestor");
            return;
        }
    }
    let Some(actor_uri) = ap_parse::attributed_to(document) else {
        return;
    };
    let author = crawl.ensure_actor(actor_uri).await;
    let Some(author) = author else {
        crawl.fetch_failed("a Misskey ancestor author could not be fetched");
        return;
    };
    let id = published_id(uri, document.get("published").and_then(Value::as_str));
    let quote_fetch = crate::quote::QuoteFetch::Follow {
        signer: crawl.signer,
        budget: crawl.budget,
    };
    if let Err(error) = crate::activitypub::ingest_note_backfill(
        crawl.state,
        &author,
        document,
        Some(&id),
        quote_fetch,
    )
    .await
    {
        tracing::debug!(
            note = %uri,
            message = error.message(),
            "skipped a Misskey ancestor note"
        );
    }
}

async fn children(
    crawl: &mut Crawl<'_>,
    origin: &str,
    note_id: &str,
    limit: usize,
) -> Option<Vec<Value>> {
    let limit = u32::try_from(limit).ok()?;
    let body = serde_json::json!({
        "noteId": note_id,
        "limit": limit,
        "depth": CHILDREN_DEPTH,
    });
    let answer = post_json(crawl, origin, CHILDREN_PATH, &body).await?;
    Some(children_notes(&answer))
}

/// One signed JSON `POST` to the peer's Misskey API inside the crawl's budget.
async fn post_json(crawl: &mut Crawl<'_>, origin: &str, path: &str, body: &Value) -> Option<Value> {
    let url = url::Url::parse(&format!("{origin}{path}")).ok()?;
    ap_parse::validated_url(url.as_str())?;
    let host = url.host_str()?.to_ascii_lowercase();
    if !crawl.begin_request() {
        return None;
    }
    let left = crawl.left()?;
    let Some(permit) = crawl
        .state
        .remote_budget()
        .acquire_wait(&host, left.min(Duration::from_secs(10)))
        .await
    else {
        crawl.budget.refuse();
        crawl.retry_later = true;
        crawl.truncate();
        return None;
    };
    let _permit = permit;
    let client = match tokio::time::timeout(left, crate::remote::client_for(&url)).await {
        Ok(Ok(client)) => client,
        Ok(Err(_)) => return None,
        Err(_) => {
            crawl.budget.refuse();
            crawl.retry_later = true;
            crawl.truncate();
            return None;
        }
    };
    let payload = body.to_string();
    let mut request = client
        .post(url.as_str())
        .header(reqwest::header::ACCEPT, "application/json")
        .header(reqwest::header::CONTENT_TYPE, "application/json");
    if let Some(signer) = crawl.signer {
        if let Some(headers) =
            crate::remote::sign_request(signer, "POST", path, &host, payload.as_bytes())
        {
            for (name, value) in headers.pairs() {
                request = request.header(name, value);
            }
        }
    }
    let left = crawl.left()?;
    let response = match tokio::time::timeout(left, request.body(payload).send()).await {
        Ok(Ok(response)) => response,
        Ok(Err(_)) => return None,
        Err(_) => {
            crawl.budget.refuse();
            crawl.retry_later = true;
            crawl.truncate();
            return None;
        }
    };
    if !response.status().is_success() {
        return None;
    }
    let left = crawl.left()?;
    match tokio::time::timeout(left, response.json()).await {
        Ok(Ok(value)) => Some(value),
        Ok(Err(_)) => None,
        Err(_) => {
            crawl.budget.refuse();
            crawl.retry_later = true;
            crawl.truncate();
            None
        }
    }
}

#[cfg(test)]
pub(crate) mod test_hook {
    use std::collections::HashMap;
    use std::sync::{LazyLock, Mutex, PoisonError};

    use super::EmojiLookup;

    static RESPONSES: LazyLock<Mutex<HashMap<(String, String), EmojiLookup>>> =
        LazyLock::new(|| Mutex::new(HashMap::new()));

    pub(crate) fn install(host: &str, shortcode: &str, url: Option<&str>) {
        let outcome = url.map_or(EmojiLookup::Miss, |url| EmojiLookup::Hit(url.to_owned()));
        RESPONSES
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert((host.to_ascii_lowercase(), shortcode.to_owned()), outcome);
    }

    pub(super) fn local_emoji(host: &str, shortcode: &str) -> Option<EmojiLookup> {
        let key = (host.to_ascii_lowercase(), shortcode.to_owned());
        RESPONSES
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get(&key)
            .map(|outcome| match outcome {
                EmojiLookup::Hit(url) => EmojiLookup::Hit(url.clone()),
                EmojiLookup::Miss => EmojiLookup::Miss,
                EmojiLookup::Transient => EmojiLookup::Transient,
            })
    }
}
