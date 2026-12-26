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

use std::collections::{HashMap, VecDeque};

use serde_json::Value;

use nodus_server_store::statuses;

use self::parse::{children_notes, note_document, note_route, note_uri};
use super::parse as ap_parse;
use super::{Crawl, ReplyTask, MAX_ANCESTOR_DEPTH, MAX_REPLIES, MAX_REPLY_DEPTH};
use crate::backfill::published_id;

const CHILDREN_PATH: &str = "/api/notes/children";
const CONVERSATION_PATH: &str = "/api/notes/conversation";
const SHOW_PATH: &str = "/api/notes/show";
/// One level per call: recursion is ours so every child's parent is the note that named it.
const CHILDREN_DEPTH: u32 = 1;
/// Misskey accepts larger limits, but one reply request should stay a modest batch.
const CHILDREN_LIMIT_MAX: usize = 50;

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
        let Some(document) = canonical_note(crawl, &uri, fallback, parent_uri).await else {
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
    fallback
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
        let Some(document) = note_document(note, &origin, parent_uri) else {
            break;
        };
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
    if let Err(error) = crate::activitypub::ingest_note_with_id(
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
        return;
    }
    if let Ok(Some(row)) = statuses::by_uri(pool, uri).await {
        crawl.record_new_status(row.id);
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
    let _permit = if let Some(permit) = crawl.state.remote_budget().acquire(&host).await {
        permit
    } else {
        crawl.budget.refuse();
        crawl.truncate();
        return None;
    };
    let left = crawl.left()?;
    let client = match tokio::time::timeout(left, crate::remote::client_for(&url)).await {
        Ok(Ok(client)) => client,
        Ok(Err(_)) => return None,
        Err(_) => {
            crawl.budget.refuse();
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
            crawl.truncate();
            None
        }
    }
}
