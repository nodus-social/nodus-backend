//! The server side of ActivityPub: actors, notes, collections, WebFinger and inbox.
//!
//! Handlers build the same `nodus-activitypub-sdk` documents a reader parses, so a
//! server response and a remote parse cannot drift into two shapes. Storage and
//! policy stay in `nodus-server-store`; this module only maps rows to protocol
//! documents and protocol requests to store calls.

use std::collections::HashSet;
use std::net::{Ipv4Addr, Ipv6Addr};
use std::time::Duration;

use axum::body::Bytes;
use axum::extract::{OriginalUri, Path, Query, State};
use axum::http::{header, HeaderMap, HeaderValue, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use chrono::SecondsFormat;
use rsa::pkcs8::{EncodePrivateKey, EncodePublicKey, LineEnding};
use rsa::rand_core::OsRng;
use rsa::RsaPrivateKey;
use serde::Deserialize;
use serde_json::{json, Map, Value};
use sqlx::types::Json as SqlJson;

use nodus_server_core::limits::{LIBRARY_MAX_ITEMS, PAGE_MAX};
use nodus_server_core::PageParams;
use nodus_server_federation::{parse_header, prepare, verify_prepared};
use nodus_server_sdk::activitypub::context::activity_context;
use nodus_server_sdk::activitypub::{
    Activity, ActivityKind, ActivityObject, Actor, Attachment, Collection, CollectionPage, Mention,
    Note, Webfinger, WebfingerLink,
};
use nodus_server_store::accounts::{self, AccountRow};
use nodus_server_store::libraries;
use nodus_server_store::media;
use nodus_server_store::polls;
use nodus_server_store::relay;
use nodus_server_store::statuses::{self, EventWindow, StatusDetails, StatusPlace, StatusRow};

use crate::auth::Peer;
use crate::dto::profile_picture_url;
use crate::error::{ApiError, ApiResult};
use crate::media::ProfileSlot;
use crate::state::AppState;

/// A protocol document with its media type.
trait Document {
    const CONTENT_TYPE: &'static str;

    fn document(&self) -> Value;
}

impl Document for Actor {
    const CONTENT_TYPE: &'static str = "application/activity+json";

    fn document(&self) -> Value {
        self.to_json()
    }
}

impl Document for Note {
    const CONTENT_TYPE: &'static str = "application/activity+json";

    fn document(&self) -> Value {
        self.to_json()
    }
}

impl Document for Value {
    const CONTENT_TYPE: &'static str = "application/activity+json";

    fn document(&self) -> Value {
        self.clone()
    }
}

impl Document for Collection {
    const CONTENT_TYPE: &'static str = "application/activity+json";

    fn document(&self) -> Value {
        self.to_json()
    }
}

impl Document for Webfinger {
    const CONTENT_TYPE: &'static str = "application/jrd+json";

    fn document(&self) -> Value {
        self.to_json()
    }
}

struct OutboxPage {
    value: Value,
}

impl Document for OutboxPage {
    const CONTENT_TYPE: &'static str = "application/activity+json";

    fn document(&self) -> Value {
        self.value.clone()
    }
}

struct InstanceActor(Value);

impl Document for InstanceActor {
    const CONTENT_TYPE: &'static str = "application/activity+json";

    fn document(&self) -> Value {
        self.0.clone()
    }
}

/// Builds the routes an ActivityPub peer calls. They live at the domain root, not under
/// `/api`, because a peer discovers them from WebFinger and the actor document.
pub fn router(state: AppState) -> Router {
    Router::new()
        .route("/.well-known/webfinger", get(webfinger))
        .route("/inbox", post(shared_inbox))
        .route("/actor", get(instance_actor))
        .route("/users/{username}", get(actor))
        .route("/users/{username}/outbox", get(outbox))
        .route(
            "/users/{username}/libraries/{slug}",
            get(library_collection),
        )
        .route("/users/{username}/followers", get(followers))
        .route("/users/{username}/following", get(following))
        .route("/users/{username}/inbox", post(inbox))
        .route("/statuses/{id}", get(note))
        .layer(axum::extract::DefaultBodyLimit::max(1024 * 1024))
        .with_state(state)
}

#[derive(Debug, Deserialize)]
struct WebfingerQuery {
    resource: String,
}

/// The local account a peer addresses by username, unless deletion or suspension has taken
/// it out of the public view.
async fn public_local_account(state: &AppState, username: &str) -> ApiResult<AccountRow> {
    let account = accounts::local_by_username(state.store().pool(), username)
        .await?
        .ok_or_else(|| ApiError::not_found("No such account"))?;
    if account.deleted_at.is_some() || account.suspended_at.is_some() {
        return Err(ApiError::not_found("No such account"));
    }
    Ok(account)
}

async fn webfinger(
    State(state): State<AppState>,
    Query(query): Query<WebfingerQuery>,
) -> ApiResult<Response> {
    let username = local_username(&query.resource, &state.instance().domain)
        .ok_or_else(|| ApiError::not_found("No such account"))?;
    // The key we sign outbound fetches with belongs to the instance actor, and peers
    // derive its handle from the actor document (`instance.actor@host`, the legacy
    // Mastodon name, or `host@host`, which Mastodon publishes now). None of those is a
    // row in `accounts`, so without this branch every enforcing peer sees a 404 the
    // moment it tries to resolve the signer.
    if is_instance_actor(&username, &state.instance().domain) {
        return Ok(document_response(&instance_webfinger(&state)));
    }
    let account = public_local_account(&state, &username).await?;
    let account = ensure_identity(&state, account).await?;
    let actor = actor_url(&state, &account);
    let document = Webfinger::for_actor(
        &account.username,
        &state.instance().domain,
        &actor,
        &state.instance().url(&format!("/@{}", account.username)),
    );
    Ok(document_response(&document))
}

async fn actor(State(state): State<AppState>, Path(username): Path<String>) -> ApiResult<Response> {
    let account = public_local_account(&state, &username).await?;
    let account = ensure_identity(&state, account).await?;
    Ok(document_response(&actor_document(&state, &account)))
}

/// The actor this instance signs as. It answers even before a key exists, because a peer
/// that cached this URL must not get a 404 the day the operator adds one.
async fn instance_actor(State(state): State<AppState>) -> Response {
    let id = state.instance().url("/actor");
    let inbox = state.instance().url("/inbox");
    let mut document = json!({
        "@context": "https://www.w3.org/ns/activitystreams",
        "id": &id,
        "type": "Application",
        "preferredUsername": INSTANCE_ACTOR_USERNAME,
        "name": state.instance().title,
        "url": &id,
        "inbox": &inbox,
        "endpoints": { "sharedInbox": &inbox },
    });
    if let Some(key) = state.federation() {
        document["publicKey"] = json!({
            "id": key.key_id(),
            "owner": &id,
            "publicKeyPem": key.public_pem(),
        });
    }
    document_response(&InstanceActor(document))
}

#[derive(Debug, Deserialize)]
struct LibraryQuery {
    page: Option<bool>,
    after_position: Option<i32>,
}

/// `GET /users/{name}/libraries/{slug}` — a library as an AS2 `OrderedCollection`.
///
/// Hand-built rather than routed through the sdk's `Collection`, because a library
/// carries four fields the generic type has no place for: `name`, `summary`, the
/// `attachment` that tells a reader how to interpret the URIs (`format`), and the
/// timestamps. The page is an ordinary `OrderedCollectionPage` and does reuse the shape
/// the outbox serves.
///
/// Private libraries are a `404` for everyone, the owner included: the AP document is a
/// peer-facing view, and a slug is not a capability. `unlisted` is served by slug but is
/// never linked from the actor document, so it is reachable only by a reader who already
/// has the address.
async fn library_collection(
    State(state): State<AppState>,
    Path((username, slug)): Path<(String, String)>,
    Query(query): Query<LibraryQuery>,
) -> ApiResult<Response> {
    let account = public_local_account(&state, &username).await?;
    let account = ensure_identity(&state, account).await?;
    let library = libraries::library_by_slug(state.store().pool(), &account.id, &slug)
        .await?
        .ok_or_else(|| ApiError::not_found("No such library"))?;
    if library.visibility == "private" {
        return Err(ApiError::not_found("No such library"));
    }

    // A library holds at most `LIBRARY_MAX_ITEMS`, so the totals below are one honest
    // read rather than a second count query that could disagree with the page.
    let rows = libraries::items(
        state.store().pool(),
        &library.id,
        -1,
        i64::from(LIBRARY_MAX_ITEMS),
    )
    .await?;
    let ids: Vec<String> = rows
        .iter()
        .filter_map(|row| row.status_id.clone())
        .collect();
    let statuses = statuses::by_ids(state.store().pool(), &ids).await?;
    let live: HashSet<String> = statuses
        .into_iter()
        .filter(|status| {
            matches!(status.visibility.as_str(), "public" | "unlisted")
                && status.quarantined_at.is_none()
        })
        .map(|status| status.id)
        .collect();
    let emitted: Vec<&libraries::LibraryItemRow> = rows
        .iter()
        .filter(|row| row.status_id.as_deref().is_some_and(|id| live.contains(id)))
        .collect();
    let total = emitted.len();

    let collection_url = format!("{}/libraries/{}", actor_url(&state, &account), slug);
    let published = library
        .created_at
        .to_rfc3339_opts(SecondsFormat::Secs, true);
    let updated = library
        .updated_at
        .to_rfc3339_opts(SecondsFormat::Secs, true);
    let attachment = json!([{
        "type": "Document",
        "mediaType": "application/vnd.nodus.library+json",
        "name": "format",
        "content": library.format,
    }]);

    if !query.page.unwrap_or(false) {
        let mut document = json!({
            "@context": activity_context(),
            "id": &collection_url,
            "type": "OrderedCollection",
            "name": library.name,
            "summary": library.summary,
            "totalItems": total,
            "published": published,
            "updated": updated,
            "attachment": attachment,
        });
        if total > 0 {
            document["first"] = json!(format!("{collection_url}?page=true"));
        }
        return Ok(document_response(&document));
    }

    let after = query.after_position.unwrap_or(-1);
    let start = emitted
        .iter()
        .position(|row| row.position > after)
        .unwrap_or(emitted.len());
    let end = (start + PAGE_MAX as usize).min(emitted.len());
    let page_rows = &emitted[start.min(emitted.len())..end];
    let ordered: Vec<Value> = page_rows.iter().map(|row| json!(row.status_uri)).collect();
    let page_id = format!("{collection_url}?page=true&after_position={after}");
    let next = (end < emitted.len()).then(|| {
        format!(
            "{collection_url}?page=true&after_position={}",
            page_rows.last().map_or(after, |row| row.position)
        )
    });
    Ok(document_response(
        &CollectionPage {
            items: ordered,
            next,
            total_items: u64::try_from(total).unwrap_or_default(),
        }
        .to_json(&page_id, &collection_url),
    ))
}

#[derive(Debug, Deserialize)]
struct OutboxQuery {
    page: Option<bool>,
    max_id: Option<String>,
}

async fn outbox(
    State(state): State<AppState>,
    Path(username): Path<String>,
    Query(query): Query<OutboxQuery>,
) -> ApiResult<Response> {
    let account = public_local_account(&state, &username).await?;
    let account = ensure_identity(&state, account).await?;
    let actor = actor_url(&state, &account);
    let collection_url = format!("{actor}/outbox");
    if !query.page.unwrap_or(false) {
        return Ok(document_response(&Collection {
            id: collection_url.clone(),
            total_items: u64::try_from(account.statuses_count).unwrap_or_default(),
            first: Some(format!("{collection_url}?page=true")),
        }));
    }

    let max_id = query
        .max_id
        .as_deref()
        .map(|raw| {
            raw.parse::<nodus_server_core::Id>()
                .map_err(|_| ApiError::unprocessable("max_id must be a valid id"))
        })
        .transpose()?;
    let page = statuses::account_page(
        state.store().pool(),
        &account.id,
        PageParams::new().with_max_id(max_id).with_limit(Some(20)),
    )
    .await?;
    let mut items = Vec::with_capacity(page.items.len());
    for row in &page.items {
        items.push(status_activity(&state, row, &account).await?.to_json());
    }
    let next = page
        .next_max_id
        .map(|id| format!("{collection_url}?page=true&max_id={id}"));
    let page_id = match max_id {
        Some(id) => format!("{collection_url}?page=true&max_id={id}"),
        None => format!("{collection_url}?page=true"),
    };
    Ok(document_response(&OutboxPage {
        value: CollectionPage {
            items,
            next,
            total_items: u64::try_from(account.statuses_count).unwrap_or_default(),
        }
        .to_json(&page_id, &collection_url),
    }))
}

async fn followers(
    State(state): State<AppState>,
    Path(username): Path<String>,
) -> ApiResult<Response> {
    collection_for(&state, &username, "followers", |account| {
        u64::try_from(account.followers_count).unwrap_or_default()
    })
    .await
}

async fn following(
    State(state): State<AppState>,
    Path(username): Path<String>,
) -> ApiResult<Response> {
    collection_for(&state, &username, "following", |account| {
        u64::try_from(account.following_count).unwrap_or_default()
    })
    .await
}

async fn collection_for(
    state: &AppState,
    username: &str,
    name: &str,
    count: impl FnOnce(&AccountRow) -> u64,
) -> ApiResult<Response> {
    let account = public_local_account(state, username).await?;
    let account = ensure_identity(state, account).await?;
    let collection_url = format!("{}/{name}", actor_url(state, &account));
    Ok(document_response(&Collection {
        id: collection_url.clone(),
        total_items: count(&account),
        first: Some(format!("{collection_url}?page=true")),
    }))
}

async fn note(State(state): State<AppState>, Path(id): Path<String>) -> ApiResult<Response> {
    let row = statuses::by_id(state.store().pool(), &id)
        .await?
        .ok_or_else(|| ApiError::not_found("Record not found"))?;
    // Only a local, public-facing post is a note this instance publishes. A quarantined
    // post or one written by a deleted or suspended account is gone from this surface.
    if !row.local
        || row.quarantined_at.is_some()
        || !matches!(row.visibility.as_str(), "public" | "unlisted")
    {
        return Err(ApiError::not_found("Record not found"));
    }
    if let Some(group_id) = row.group_id.as_deref() {
        if !nodus_server_store::groups::group_visible_to(state.store().pool(), group_id, None)
            .await?
        {
            return Err(ApiError::not_found("Record not found"));
        }
    }
    let account = state
        .store()
        .account(&row.account_id)
        .await?
        .ok_or_else(|| ApiError::not_found("Record not found"))?;
    if account.deleted_at.is_some() || account.suspended_at.is_some() {
        return Err(ApiError::not_found("Record not found"));
    }
    let (value, _) = status_object(&state, &row, &account).await?;
    Ok(document_response(&value))
}

struct InboundContext<'a> {
    inbox: &'static str,
    path: &'a str,
    remote_ip: Option<String>,
}

impl InboundContext<'_> {
    fn warn(
        &self,
        status: StatusCode,
        reason: &str,
        key_id: Option<&str>,
        kind: Option<&str>,
        actor: Option<&str>,
    ) {
        tracing::warn!(
            method = "POST",
            path = %self.path,
            inbox = self.inbox,
            remote_ip = self.remote_ip.as_deref().unwrap_or("-"),
            status = status.as_u16(),
            activity_kind = kind.unwrap_or("-"),
            actor = actor.unwrap_or("-"),
            key_id = key_id.unwrap_or("-"),
            reason = %reason,
            "rejected inbound activity"
        );
    }
}

struct VerifiedActivity {
    activity: Activity,
    key_id: String,
}

async fn inbox(
    State(state): State<AppState>,
    Path(username): Path<String>,
    headers: HeaderMap,
    OriginalUri(uri): OriginalUri,
    peer: Peer,
    body: Bytes,
) -> ApiResult<StatusCode> {
    accept_activity(
        &state,
        Some(&username),
        &headers,
        &uri,
        &body,
        peer.0.map(|address| address.ip().to_string()),
    )
    .await
}

async fn shared_inbox(
    State(state): State<AppState>,
    headers: HeaderMap,
    OriginalUri(uri): OriginalUri,
    peer: Peer,
    body: Bytes,
) -> ApiResult<StatusCode> {
    accept_activity(
        &state,
        None,
        &headers,
        &uri,
        &body,
        peer.0.map(|address| address.ip().to_string()),
    )
    .await
}

async fn accept_activity(
    state: &AppState,
    username: Option<&str>,
    headers: &HeaderMap,
    uri: &axum::http::Uri,
    body: &[u8],
    remote_ip: Option<String>,
) -> ApiResult<StatusCode> {
    let context = InboundContext {
        inbox: if username.is_some() { "user" } else { "shared" },
        path: uri.path(),
        remote_ip,
    };
    if let Some(username) = username {
        match accounts::local_by_username(state.store().pool(), username).await {
            Ok(Some(_)) => {}
            Ok(None) => {
                let error = ApiError::not_found("No such account");
                context.warn(error.status(), error.message(), None, None, None);
                return Err(error);
            }
            Err(error) => {
                let error = ApiError::from(error);
                context.warn(error.status(), error.message(), None, None, None);
                return Err(error);
            }
        }
    }
    let verified = verify_signature(state, headers, uri, body, &context).await?;
    if let Err(error) = ingest_activity(state, &verified.activity).await {
        context.warn(
            error.status(),
            error.message(),
            Some(&verified.key_id),
            Some(verified.activity.kind.as_str()),
            Some(&verified.activity.actor),
        );
        return Err(error);
    }
    tracing::info!(
        method = "POST",
        path = %context.path,
        inbox = context.inbox,
        remote_ip = context.remote_ip.as_deref().unwrap_or("-"),
        status = StatusCode::ACCEPTED.as_u16(),
        key_id = %verified.key_id,
        kind = %verified.activity.kind.as_str(),
        actor = %verified.activity.actor,
        "accepted inbound activity"
    );
    Ok(StatusCode::ACCEPTED)
}

/// Best-effort metadata for logging a rejected request without ever exposing header values.
fn signature_key_id(headers: &HeaderMap) -> Option<String> {
    let raw = headers.get("signature")?.to_str().ok()?;
    parse_header(raw).ok().map(|params| params.key_id)
}

fn body_activity_hint(body: &[u8]) -> (Option<String>, Option<String>) {
    let Ok(value) = serde_json::from_slice::<Value>(body) else {
        return (None, None);
    };
    let kind = value.get("type").and_then(Value::as_str).map(str::to_owned);
    let actor = match value.get("actor") {
        Some(Value::String(actor)) => Some(actor.clone()),
        Some(Value::Object(map)) => map.get("id").and_then(Value::as_str).map(str::to_owned),
        _ => None,
    };
    (kind, actor)
}

async fn verify_signature(
    state: &AppState,
    headers: &HeaderMap,
    uri: &axum::http::Uri,
    body: &[u8],
    context: &InboundContext<'_>,
) -> ApiResult<VerifiedActivity> {
    let key_id_hint = signature_key_id(headers);
    let (kind_hint, actor_hint) = body_activity_hint(body);
    let fail = |error: ApiError| {
        context.warn(
            error.status(),
            error.message(),
            key_id_hint.as_deref(),
            kind_hint.as_deref(),
            actor_hint.as_deref(),
        );
        error
    };
    let mut header_pairs = Vec::with_capacity(headers.len());
    for (name, value) in headers {
        let value = value
            .to_str()
            .map_err(|_| fail(ApiError::unauthorized("invalid header encoding")))?;
        header_pairs.push((name.as_str().to_owned(), value.to_owned()));
    }
    let prepared = prepare("POST", uri.path(), &header_pairs, body, chrono::Utc::now())
        .map_err(|error| fail(ApiError::unauthorized(error.to_string())))?;

    let value: Value = serde_json::from_slice(body)
        .map_err(|_| fail(ApiError::unprocessable("The activity is not JSON")))?;
    let activity = Activity::from_json(&value)
        .or_else(|error| {
            flag_activity(&value)
                .or_else(|| emoji_react_activity(&value))
                .ok_or_else(|| ApiError::unprocessable(error.to_string()))
        })
        .map_err(fail)?;

    let key_id = prepared.params.key_id.clone();
    let key_actor = key_id.split('#').next().unwrap_or(&key_id);
    if key_actor.is_empty() || key_actor != activity.actor {
        return Err(fail(ApiError::unauthorized(
            "signing key does not match activity actor",
        )));
    }

    let parsed_actor = validate_remote_url(key_actor)
        .map_err(|_| fail(ApiError::unauthorized("signing key actor URL is invalid")))?;
    let domain = parsed_actor
        .host_str()
        .ok_or_else(|| fail(ApiError::unauthorized("signing key actor URL has no host")))?;
    ensure_domain_allowed(state, domain).await.map_err(fail)?;

    // Our own actors answer from local data: a POST signed by this instance (an operator
    // tool, a second service on the same key) must not be refused by the unsigned HTTP
    // fetch that secure mode itself closes.
    if let Some(pem) = crate::authorized_fetch::local_actor_key(state, key_actor, &key_id)
        .await
        .map_err(fail)?
    {
        return verify_prepared(&prepared, &pem)
            .map(|()| VerifiedActivity { activity, key_id })
            .map_err(|error| fail(ApiError::unauthorized(error.to_string())));
    }
    // A peer we already hold a key for is authenticated from that key, so delivery costs
    // no request to the sender's host — a peer whose host no longer resolves still gets
    // its activities in, and a busy instance does not dial every peer on every delivery.
    // The lookup is by `key_actor`, which the check above tied to `activity.actor`, so a
    // key learned for one actor is never tried against an activity claiming to be
    // another. A key we hold that does not verify is not fatal: the peer may have
    // rotated it, and the fetch below is how that converges.
    if let Some(pem) = crate::authorized_fetch::known_actor_key(state, key_actor)
        .await
        .map_err(fail)?
    {
        if verify_prepared(&prepared, &pem).is_ok() {
            return Ok(VerifiedActivity { activity, key_id });
        }
    }
    let actor = state
        .fediverse_client()
        .actor_url(key_actor)
        .await
        .map_err(|error| fail(ApiError::unauthorized(error.to_string())))?;
    if actor.id != key_actor {
        return Err(fail(ApiError::unauthorized(
            "fetched actor id does not match signing key",
        )));
    }
    if let Some(public_key_id) = actor.public_key_id.as_deref() {
        if public_key_id != key_id {
            return Err(fail(ApiError::unauthorized(
                "signing key id does not match actor public key",
            )));
        }
    }
    let pem = actor
        .public_key_pem
        .clone()
        .ok_or_else(|| fail(ApiError::unauthorized("Actor has no public key")))?;
    verify_prepared(&prepared, &pem)
        .map_err(|error| fail(ApiError::unauthorized(error.to_string())))?;
    let _ = upsert_remote_actor(state, key_actor, domain, &actor)
        .await
        .map_err(fail)?;
    Ok(VerifiedActivity { activity, key_id })
}

async fn ingest_activity(state: &AppState, activity: &Activity) -> ApiResult<()> {
    // A suspended actor is not talked to and does not get to talk: its activities are
    // acknowledged (so the sender stops retrying) and dropped before they touch anything.
    let action =
        nodus_server_store::remote_moderation::active_action(state.store().pool(), &activity.actor)
            .await?;
    if action.as_deref() == Some(nodus_server_store::remote_moderation::SUSPEND) {
        tracing::info!(
            actor = %activity.actor,
            kind = %activity.kind.as_str(),
            "dropped inbound activity from a suspended remote account"
        );
        return Ok(());
    }
    // Relay answers and relay announcements are instance infrastructure, not a person's
    // activity: they are matched against the relay table before the actor is resolved, so a
    // relay that serves no actor document is still answered instead of failing the inbox.
    if matches!(activity.kind, ActivityKind::Accept | ActivityKind::Reject)
        && relay_answer(state, activity).await?
    {
        return Ok(());
    }
    if activity.kind == ActivityKind::Announce && relay_announce(state, activity).await? {
        return Ok(());
    }
    let remote = ensure_remote_actor(state, &activity.actor).await?;
    match activity.kind {
        ActivityKind::Follow => {
            if let Some(target) = activity_target_id(activity) {
                follow_local(state, &remote, target, activity.id.as_deref()).await?;
            }
        }
        ActivityKind::Undo => undo_local(state, &remote, activity).await?,
        ActivityKind::Like | ActivityKind::EmojiReact => {
            if let Some(target) = activity_target_id(activity) {
                react_local(state, &remote, target, reaction_content(activity)).await?;
            }
        }
        ActivityKind::Announce => {
            if let Some(target) = activity_target_id(activity) {
                let published = activity.extra.get("published").and_then(Value::as_str);
                boost_local(state, &remote, target, activity.id.as_deref(), published).await?;
            }
        }
        ActivityKind::Create => {
            if let ActivityObject::Value(value) = &activity.object {
                ingest_note(state, &remote, value).await?;
            }
        }
        ActivityKind::Delete => delete_remote_object(state, &remote, activity).await?,
        ActivityKind::Update => update_remote_object(state, &remote, activity).await?,
        ActivityKind::Block => {
            nodus_server_store::blocks::record_remote_block(state.store().pool(), &activity.actor)
                .await?;
        }
        ActivityKind::Flag => report_remote_flag(state, &remote, activity).await?,
        ActivityKind::Move => move_remote_actor(state, &remote, activity).await?,
        ActivityKind::Accept | ActivityKind::Reject => {
            answer_outbound_follow(
                state,
                &remote,
                activity.kind == ActivityKind::Accept,
                activity,
            )
            .await?;
        }
        _ => {}
    }
    Ok(())
}

/// Applies a relay's `Accept` or `Reject` to the subscription whose `Follow` it names.
///
/// The relay echoes the `Follow` id as the activity's object, which is why it is stored:
/// the answer is matched by that id rather than by an actor URL a relay may spell its own
/// way. Only a pending subscription's own relay host can answer it: the id is deterministic,
/// so without that check any remote actor could flip a subscription's state. `false` means
/// no subscription names that `Follow`, so the activity is not ours and the caller can
/// ignore it as it did before.
async fn relay_answer(state: &AppState, activity: &Activity) -> ApiResult<bool> {
    let Some(follow_id) = follow_id_of(activity) else {
        return Ok(false);
    };
    let Some(row) = relay::by_follow_activity(state.store().pool(), follow_id).await? else {
        return Ok(false);
    };
    if row.state != relay::PENDING || !same_host(&row.actor_uri, &activity.actor) {
        tracing::warn!(
            relay = %row.actor_uri,
            actor = %activity.actor,
            state = %row.state,
            kind = %activity.kind.as_str(),
            "ignored a relay answer that does not match a pending subscription"
        );
        return Ok(true);
    }
    let accepted = activity.kind == ActivityKind::Accept;
    let state_name = if accepted {
        relay::ACCEPTED
    } else {
        relay::REJECTED
    };
    relay::set_state(state.store().pool(), &row.id, state_name).await?;
    tracing::info!(
        relay = %row.actor_uri,
        accepted,
        "relay answered our follow"
    );
    Ok(true)
}

/// Applies a peer's `Accept` or `Reject` to a local follow that was waiting for it.
///
/// Only the remote actor a local account followed may answer its `Follow`, and the
/// deterministic `#follows/<remote actor>` activity id ties the answer to that pair.
/// The store only changes a `pending` row, so a stale or repeated answer is harmless.
async fn answer_outbound_follow(
    state: &AppState,
    remote: &AccountRow,
    accepted: bool,
    activity: &Activity,
) -> ApiResult<()> {
    let Some(follow_id) = follow_id_of(activity) else {
        return Ok(());
    };
    let Some(local_actor) = outbound_follow_local_actor(follow_id, &activity.actor) else {
        tracing::debug!(
            actor = %activity.actor,
            follow_id = %follow_id,
            "ignored follow answer that does not name a local follow"
        );
        return Ok(());
    };
    let Some(local) = local_target(state, local_actor).await? else {
        return Ok(());
    };
    if actor_url(state, &local) != local_actor {
        return Ok(());
    }
    let pool = state.store().pool();
    let changed = if accepted {
        nodus_server_store::social::accept_follow(pool, &remote.id, &local.id).await?
    } else {
        nodus_server_store::social::reject_follow(pool, &remote.id, &local.id).await?
    };
    if changed {
        tracing::info!(
            local_actor = %local_actor,
            remote_actor = %activity.actor,
            accepted,
            "remote actor answered our follow"
        );
    }
    Ok(())
}

/// The local actor named by an outbound `Follow` id when the target matches the answering
/// remote actor. `pointing` in `outbox` builds these ids as `<actor>#follows/<object>`.
fn outbound_follow_local_actor<'a>(follow_id: &'a str, remote_actor: &str) -> Option<&'a str> {
    let (local_actor, target) = follow_id.split_once("#follows/")?;
    (target == remote_actor && !local_actor.is_empty()).then_some(local_actor)
}

/// The `id` of the `Follow` an `Accept` or `Reject` answers.
///
/// Relays embed the whole `Follow` rather than citing its id, so all three shapes the
/// parser can produce are read here: a bare id, an embedded object, an embedded activity.
fn follow_id_of(activity: &Activity) -> Option<&str> {
    match &activity.object {
        ActivityObject::Id(id) => Some(id.as_str()),
        ActivityObject::Value(value) => value.get("id").and_then(Value::as_str),
        ActivityObject::Activity(inner) => inner.id.as_deref(),
    }
}

/// Whether this `Announce` came from the accepted relay itself.
///
/// Ingesting what a relay announces is a separate slice. Until then the activity is
/// acknowledged with a log line naming that gap, so the relay stops retrying and an
/// operator can see the traffic arriving rather than wonder where it went. Only an accepted
/// subscription's exact actor is dropped here: matching by host would swallow an ordinary
/// boost from every account on the relay's instance.
async fn relay_announce(state: &AppState, activity: &Activity) -> ApiResult<bool> {
    let subscribed = relay::list(state.store().pool())
        .await?
        .into_iter()
        .any(|row| row.state == relay::ACCEPTED && row.actor_uri == activity.actor);
    if !subscribed {
        return Ok(false);
    }
    tracing::warn!(
        actor = %activity.actor,
        "relay announcement acknowledged; relay ingestion is not implemented"
    );
    Ok(true)
}

/// Whether two URLs name the same host.
///
/// A relay's inbox and the actor that answers a `Follow` need not be the same URL, so the
/// host is the strongest match available without fetching the relay's actor document.
fn same_host(left: &str, right: &str) -> bool {
    let host = |raw: &str| {
        url::Url::parse(raw)
            .ok()
            .and_then(|url| url.host_str().map(str::to_owned))
    };
    host(left).is_some() && host(left) == host(right)
}

/// A `Flag` whose object is a list.
///
/// Mastodon reports name the reported account and its posts together, and the SDK's object
/// parser only accepts one id or one embedded document. The signature covers the body, so
/// the same verification applies once the document is shaped into an activity here.
fn flag_activity(value: &Value) -> Option<Activity> {
    if value.get("type").and_then(Value::as_str) != Some("Flag")
        || !value.get("object").is_some_and(Value::is_array)
    {
        return None;
    }
    let mut extra = Map::new();
    for key in ["content", "summary"] {
        if let Some(field) = value.get(key) {
            extra.insert(key.to_owned(), field.clone());
        }
    }
    Some(Activity {
        id: value.get("id").and_then(Value::as_str).map(str::to_owned),
        kind: ActivityKind::Flag,
        actor: value.get("actor")?.as_str()?.to_owned(),
        object: ActivityObject::Value(value.get("object")?.clone()),
        to: Vec::new(),
        cc: Vec::new(),
        extra,
    })
}

/// An `EmojiReact`, which the SDK's activity parser does not know.
///
/// Misskey sends a peer's custom reaction as its own activity type. It is shaped into the
/// `Like` the ingest path already handles, with the glyph kept in `extra`, so signature
/// verification and every guard run exactly as they do for a favourite.
fn emoji_react_activity(value: &Value) -> Option<Activity> {
    if value.get("type").and_then(Value::as_str) != Some("EmojiReact") {
        return None;
    }
    let mut extra = Map::new();
    if let Some(content) = value.get("content") {
        extra.insert("content".to_owned(), content.clone());
    }
    Some(Activity {
        id: value.get("id").and_then(Value::as_str).map(str::to_owned),
        kind: ActivityKind::Like,
        actor: value.get("actor")?.as_str()?.to_owned(),
        object: ActivityObject::Id(value.get("object")?.as_str()?.to_owned()),
        to: Vec::new(),
        cc: Vec::new(),
        extra,
    })
}

fn activity_target_id(activity: &Activity) -> Option<&str> {
    match &activity.object {
        ActivityObject::Id(id) => Some(id),
        _ => None,
    }
}

fn delete_target_id(activity: &Activity) -> Option<&str> {
    match &activity.object {
        ActivityObject::Id(id) => Some(id),
        ActivityObject::Value(value) => value.get("id").and_then(Value::as_str),
        ActivityObject::Activity(_) => None,
    }
}

/// Whether an actor document carries Misskey's extension keys.
///
/// The SDK's `Actor` parser consumes `@context`, so a Misskey actor that only names its
/// namespace there cannot be recognised after parsing; the `_misskey_*` keys are the
/// marker Misskey puts on its actor documents and the only one left in `extra`.
fn actor_marks_misskey(actor: &Actor) -> bool {
    actor.extra.keys().any(|key| key.starts_with("_misskey_"))
}

/// The actor URIs a document redirects to, as `alsoKnownAs`.
fn also_known_as(actor: &Actor) -> Vec<String> {
    let Some(value) = actor.extra.get("alsoKnownAs") else {
        return Vec::new();
    };
    let items: Vec<&str> = match value {
        Value::String(uri) => vec![uri.as_str()],
        Value::Array(items) => items.iter().filter_map(Value::as_str).collect(),
        _ => Vec::new(),
    };
    items
        .into_iter()
        .filter(|uri| validate_remote_url(uri).is_ok())
        .map(str::to_owned)
        .collect()
}

fn names_actor(aliases: &[String], actor: &str) -> bool {
    aliases.iter().any(|alias| alias == actor)
}

fn document_type(value: &Value) -> Option<&str> {
    match value.get("type")? {
        Value::String(kind) => Some(kind.as_str()),
        Value::Array(kinds) => kinds.iter().find_map(Value::as_str),
        _ => None,
    }
}

async fn delete_remote_object(
    state: &AppState,
    remote: &AccountRow,
    activity: &Activity,
) -> ApiResult<()> {
    let Some(id) = delete_target_id(activity) else {
        return Ok(());
    };
    if validate_remote_url(id).is_err() || !same_origin(id, &activity.actor) {
        return Err(ApiError::forbidden(
            "cannot delete object from another origin",
        ));
    }
    if id == activity.actor {
        if let Some(account) = accounts::by_uri(state.store().pool(), id).await? {
            statuses::delete_remote_actor(state.store().pool(), &account.id).await?;
        }
        return Ok(());
    }
    statuses::delete_remote(state.store().pool(), id, &remote.id).await?;
    Ok(())
}

async fn update_remote_object(
    state: &AppState,
    remote: &AccountRow,
    activity: &Activity,
) -> ApiResult<()> {
    let ActivityObject::Value(value) = &activity.object else {
        return Ok(());
    };
    let Some(id) = value.get("id").and_then(Value::as_str) else {
        return Ok(());
    };
    if validate_remote_url(id).is_err() || !same_origin(id, &activity.actor) {
        return Err(ApiError::forbidden(
            "cannot update object from another origin",
        ));
    }
    match document_type(value) {
        Some("Note" | "Question") => {
            let note = Note::from_json(value)
                .map_err(|error| ApiError::unprocessable(error.to_string()))?;
            update_remote_note(state, remote, activity, value, &note).await
        }
        Some("Person" | "Service" | "Application" | "Organization" | "Group") => {
            let actor = Actor::from_json(value)
                .map_err(|error| ApiError::unprocessable(error.to_string()))?;
            if actor.id != activity.actor {
                return Err(ApiError::forbidden("cannot update another actor's profile"));
            }
            update_remote_actor_document(state, value, &actor).await
        }
        _ => Ok(()),
    }
}

async fn update_remote_note(
    state: &AppState,
    remote: &AccountRow,
    activity: &Activity,
    value: &Value,
    note: &Note,
) -> ApiResult<()> {
    let actor_uri = remote.uri.as_deref().unwrap_or(&activity.actor);
    ensure_note_from_actor(state, remote, note, actor_uri).await?;
    if let Some(incoming_version) = value.get("_nodus_sync_version").and_then(Value::as_u64) {
        if let Ok(true) = nodus_server_store::sync::is_remote_version_stale(
            state.store().pool(),
            nodus_server_sdk::sync::EntityKind::Status,
            &note.id,
            incoming_version,
        )
        .await
        {
            return Ok(());
        }
    }
    let quote = crate::quote::quote_uri(value);
    let (content, content_html) = note_content(note, quote.as_deref());
    let spoiler_text = crate::html::escape_text(&note.summary);
    let status_sensitive = note.sensitive || !note.summary.trim().is_empty();
    let stored_sensitive = status_sensitive || all_attachments_sensitive(value);
    let visibility = (value.get("to").is_some() || value.get("cc").is_some())
        .then(|| addressed(&note.to, &note.cc));
    let language = note_language(note);
    let Some(row) = statuses::update_remote_content_with_details(
        state.store().pool(),
        &note.id,
        &remote.id,
        &content,
        &content_html,
        &spoiler_text,
        stored_sensitive,
        visibility,
        language.as_deref(),
        &note_details(note),
    )
    .await?
    else {
        return Ok(());
    };
    record_inline_counts(state, value, &row.id).await?;
    store_note_extras(
        state,
        remote,
        note,
        value,
        status_sensitive,
        &row,
        IngestMode::Live,
    )
    .await?;
    store_note_poll(state, value, &row).await?;
    let signer = crate::backfill::signer(state).await;
    let budget = crate::backfill::Budget::start(crate::quote::INBOUND_QUOTE_BUDGET);
    crate::quote::apply(
        state,
        &row,
        quote.as_deref(),
        crate::quote::QuoteFetch::Follow {
            signer: signer.as_ref(),
            budget: &budget,
        },
    )
    .await?;
    Ok(())
}

async fn resolve_actor_extras(
    state: &AppState,
    existing: &AccountRow,
    actor: &Actor,
) -> (Option<Value>, Option<Value>) {
    let misskey_extras = if actor_marks_misskey(actor) {
        crate::backfill::misskey_roles(state, existing).await
    } else {
        None
    };
    let (misskey_roles, misskey_decorations) = match misskey_extras {
        Some((roles, decorations)) => (roles, decorations),
        None => (None, None),
    };
    let roles = if let Some(mut roles) = crate::roles::from_actor_extra(&actor.extra) {
        let budget = crate::backfill::Budget::start(std::time::Duration::from_secs(4));
        crate::roles::populate_icon_blurhashes(state, &mut roles, &budget).await;
        Some(crate::roles::stored(&roles))
    } else {
        misskey_roles
    };
    let avatar_decorations =
        if let Some(decorations) = crate::roles::from_actor_extra_decorations(&actor.extra) {
            Some(crate::roles::stored_decorations(&decorations))
        } else {
            misskey_decorations
        };
    (roles, avatar_decorations)
}

/// Applies a freshly fetched actor document to the stored row and says which fields moved.
///
/// Split out from the HTTP handler so the comparison is testable without a peer: the
/// federation client refuses loopback, so an integration test cannot stand one up. The
/// handler is still the only caller in production.
pub async fn apply_actor_refresh(
    state: &AppState,
    existing: &AccountRow,
    actor: &Actor,
) -> ApiResult<(Vec<String>, AccountRow)> {
    let pool = state.store().pool();
    let display_name = crate::html::escape_text(&actor.name);
    let note = crate::html::sanitize_html(&actor.summary);
    let avatar_url = actor
        .avatar
        .as_deref()
        .filter(|url| validate_remote_url(url).is_ok());
    let header_url = actor
        .header
        .as_deref()
        .filter(|url| validate_remote_url(url).is_ok());
    let emojis = crate::emoji::stored(&crate::emoji::from_tags(actor.extra.get("tag")));
    let (roles, avatar_decorations) = resolve_actor_extras(state, existing, actor).await;
    let mut changed = Vec::new();
    if existing.display_name != display_name {
        changed.push("display_name".to_owned());
    }
    if existing.note != note {
        changed.push("note".to_owned());
    }
    if existing.emojis != emojis {
        changed.push("emojis".to_owned());
    }
    if roles.as_ref().is_some_and(|roles| existing.roles != *roles) {
        changed.push("roles".to_owned());
    }
    if avatar_decorations
        .as_ref()
        .is_some_and(|decos| existing.avatar_decorations != *decos)
    {
        changed.push("avatar_decorations".to_owned());
    }
    if let Some(url) = avatar_url {
        if existing.avatar_url.as_deref() != Some(url) {
            changed.push("avatar_url".to_owned());
        }
    }
    if let Some(url) = header_url {
        if existing.header_url.as_deref() != Some(url) {
            changed.push("header_url".to_owned());
        }
    }
    let avatar_changed = avatar_url.is_some_and(|url| existing.avatar_url.as_deref() != Some(url));
    let header_changed = header_url.is_some_and(|url| existing.header_url.as_deref() != Some(url));
    if avatar_changed || header_changed {
        crate::federated_media::clear_stale_profile_refs(
            pool,
            &existing.id,
            avatar_changed,
            header_changed,
        )
        .await?;
    }
    let details = crate::backfill::actor_extra_details(&actor.extra);
    changed.extend(crate::backfill::changed_profile_details(existing, &details));
    let updated = accounts::update_remote_profile(
        pool,
        &actor.id,
        &accounts::RemoteProfile {
            display_name: Some(&display_name),
            note: Some(&note),
            avatar_url,
            header_url,
            emojis: Some(&emojis),
            roles: roles.as_ref(),
            avatar_decorations: avatar_decorations.as_ref(),
            language: details.language.as_deref(),
            location: details.location.as_deref(),
            birthday: details.birthday.as_deref(),
            avatar_blurhash: details.avatar_blurhash.as_deref(),
            banner_blurhash: details.banner_blurhash.as_deref(),
            is_cat: None,
            online_status: None,
            followers_visibility: None,
            following_visibility: None,
        },
    )
    .await?
    .unwrap_or_else(|| existing.clone());

    // `movedTo` is not a typed field on `Actor`; it survives in `extra`. A document that
    // omits it says the actor is no longer moved, so it clears; an unusable value is
    // ignored rather than allowed to erase a redirect the peer already confirmed.
    let raw_moved_to = actor.extra.get("movedTo").and_then(Value::as_str);
    let moved_to = raw_moved_to.filter(|url| validate_remote_url(url).is_ok());
    let updated = if raw_moved_to.is_some() && moved_to.is_none() {
        updated
    } else if updated.moved_to.as_deref() != moved_to {
        changed.push("moved_to".to_owned());
        accounts::set_moved_to(pool, &updated.id, moved_to)
            .await?
            .unwrap_or(updated)
    } else {
        updated
    };
    accounts::set_also_known_as(pool, &actor.id, &also_known_as(actor)).await?;
    crate::federated_media::spawn_account_asset_federation(state.clone(), updated.clone());
    Ok((changed, updated))
}

async fn update_remote_actor_document(
    state: &AppState,
    value: &Value,
    actor: &Actor,
) -> ApiResult<()> {
    let pool = state.store().pool();
    let existing = accounts::by_uri(pool, &actor.id).await?;
    let avatar_url = actor
        .avatar
        .as_deref()
        .filter(|url| validate_remote_url(url).is_ok());
    let header_url = actor
        .header
        .as_deref()
        .filter(|url| validate_remote_url(url).is_ok());
    let avatar_changed = existing
        .as_ref()
        .is_some_and(|row| avatar_url.is_some_and(|url| row.avatar_url.as_deref() != Some(url)));
    let header_changed = existing
        .as_ref()
        .is_some_and(|row| header_url.is_some_and(|url| row.header_url.as_deref() != Some(url)));
    if avatar_changed || header_changed {
        crate::federated_media::clear_stale_profile_refs(
            pool,
            &actor.id,
            avatar_changed,
            header_changed,
        )
        .await?;
    }
    let display_name = value
        .get("name")
        .and_then(Value::as_str)
        .map(crate::html::escape_text);
    let note = value
        .get("summary")
        .and_then(Value::as_str)
        .map(crate::html::sanitize_html);
    let emojis = crate::emoji::stored(&crate::emoji::from_tags(value.get("tag")));
    let roles =
        crate::roles::from_actor_extra(&actor.extra).map(|roles| crate::roles::stored(&roles));
    let avatar_decorations = crate::roles::from_actor_extra_decorations(&actor.extra)
        .map(|decos| crate::roles::stored_decorations(&decos));
    let details = crate::backfill::actor_profile_details(value);
    let updated = accounts::update_remote_profile(
        pool,
        &actor.id,
        &accounts::RemoteProfile {
            display_name: display_name.as_deref(),
            note: note.as_deref(),
            avatar_url,
            header_url,
            emojis: Some(&emojis),
            roles: roles.as_ref(),
            avatar_decorations: avatar_decorations.as_ref(),
            language: details.language.as_deref(),
            location: details.location.as_deref(),
            birthday: details.birthday.as_deref(),
            avatar_blurhash: details.avatar_blurhash.as_deref(),
            banner_blurhash: details.banner_blurhash.as_deref(),
            is_cat: None,
            online_status: None,
            followers_visibility: None,
            following_visibility: None,
        },
    )
    .await?;
    let Some(updated) = updated else {
        tracing::debug!(actor = %actor.id, "ignored an update for an unknown actor");
        return Ok(());
    };
    accounts::set_also_known_as(pool, &actor.id, &also_known_as(actor)).await?;
    crate::federated_media::spawn_account_asset_federation(state.clone(), updated);
    Ok(())
}

/// A `Move` is a redirect the target has to confirm.
///
/// Without `alsoKnownAs` naming the mover on the target, any actor could point another
/// actor's followers at itself. The target's own document is the only place that consent
/// is expressed, so a move that fails the check is dropped rather than guessed at.
async fn move_remote_actor(
    state: &AppState,
    remote: &AccountRow,
    activity: &Activity,
) -> ApiResult<()> {
    // The object names the actor that is moving; an activity claiming another actor is
    // not about the key that signed it.
    if activity_target_id(activity) != Some(activity.actor.as_str()) {
        tracing::info!(
            actor = %activity.actor,
            "ignored a move whose object is not its actor"
        );
        return Ok(());
    }
    let Some(target) = activity
        .extra
        .get("target")
        .and_then(Value::as_str)
        .filter(|target| !target.is_empty())
    else {
        return Ok(());
    };
    if target == activity.actor {
        tracing::info!(actor = %activity.actor, target = %target, "ignored a move to an unusable target");
        return Ok(());
    }
    let Ok(parsed) = validate_remote_url(target) else {
        tracing::info!(actor = %activity.actor, target = %target, "ignored a move to an unusable target");
        return Ok(());
    };
    // A target on this instance may not have minted its actor URI yet, so the local table
    // is asked before the network: fetching our own domain would always fail verification.
    if let Some(local) = crate::account_move::account_for_uri(state, target)
        .await?
        .filter(|row| row.local)
    {
        return confirm_move(state, remote, activity, target, &local.also_known_as).await;
    }
    let domain = parsed
        .host_str()
        .ok_or_else(|| ApiError::unprocessable("move target has no host"))?;
    ensure_domain_allowed(state, domain).await?;
    // A cached remote target's aliases may be stale in both directions: a newly added
    // alias is absent, and a removed one still reads as consent. Always re-read the
    // target document before deciding.
    let actor = match fetch_remote_actor_document(state, target).await {
        Ok(actor) => actor,
        Err(error) => {
            tracing::info!(actor = %activity.actor, target = %target, error = %error.message(), "could not verify a move");
            return Ok(());
        }
    };
    apply_remote_move(state, remote, activity, target, domain, &actor).await
}

/// Records a `Move` against the target's freshly fetched actor document.
///
/// Split out from the inbox handler so the refresh is testable without a peer: the
/// federation client refuses loopback, so a test cannot stand one up. The handler is the
/// only production caller.
async fn apply_remote_move(
    state: &AppState,
    remote: &AccountRow,
    activity: &Activity,
    target: &str,
    domain: &str,
    actor: &Actor,
) -> ApiResult<()> {
    let fresh = upsert_remote_actor(state, target, domain, actor).await?;
    confirm_move(state, remote, activity, target, &fresh.also_known_as).await
}

/// Records the redirect once the target's current aliases name the mover.
async fn confirm_move(
    state: &AppState,
    remote: &AccountRow,
    activity: &Activity,
    target: &str,
    aliases: &[String],
) -> ApiResult<()> {
    if !names_actor(aliases, &activity.actor) {
        tracing::info!(actor = %activity.actor, target = %target, "ignored a move the target does not confirm");
        return Ok(());
    }
    accounts::set_moved_to(state.store().pool(), &remote.id, Some(target)).await?;
    Ok(())
}

/// The objects a `Flag` names.
fn flag_targets(activity: &Activity) -> Vec<String> {
    match &activity.object {
        ActivityObject::Id(id) => vec![id.clone()],
        ActivityObject::Value(Value::Array(items)) => items
            .iter()
            .filter_map(|item| match item {
                Value::String(id) => Some(id.clone()),
                other => other.get("id").and_then(Value::as_str).map(str::to_owned),
            })
            .collect(),
        ActivityObject::Value(value) => value
            .get("id")
            .and_then(Value::as_str)
            .map(|id| vec![id.to_owned()])
            .unwrap_or_default(),
        ActivityObject::Activity(_) => Vec::new(),
    }
}

async fn report_remote_flag(
    state: &AppState,
    remote: &AccountRow,
    activity: &Activity,
) -> ApiResult<()> {
    let pool = state.store().pool();
    if let Some(id) = activity.id.as_deref() {
        if nodus_server_store::moderation::report_for_activity(pool, id)
            .await?
            .is_some()
        {
            return Ok(());
        }
    }
    let mut status_ids = Vec::new();
    let mut target_account_id = None;
    for target in flag_targets(activity) {
        if let Some(account) = accounts::by_uri(pool, &target).await? {
            target_account_id.get_or_insert(account.id);
            continue;
        }
        if let Some(status) = statuses::by_uri(pool, &target).await? {
            // Only a local post is ours to act on; a cached remote one still names its author.
            if status.local {
                status_ids.push(status.id);
            }
            target_account_id.get_or_insert(status.account_id);
        }
    }
    let Some(target_account_id) = target_account_id else {
        tracing::warn!(actor = %activity.actor, "ignored a flag naming no known account");
        return Ok(());
    };
    status_ids.sort();
    status_ids.dedup();
    let comment = activity
        .extra
        .get("content")
        .and_then(Value::as_str)
        .map(crate::html::sanitize_html)
        .map(|html| html_to_plain(&html))
        .unwrap_or_default();
    nodus_server_store::moderation::create_report(
        pool,
        &nodus_server_store::moderation::NewReport {
            account_id: Some(&remote.id),
            target_account_id: &target_account_id,
            status_ids: &status_ids,
            category: "federation",
            comment: &comment,
            rule_ids: &[],
            activity_uri: activity.id.as_deref(),
        },
    )
    .await?;
    Ok(())
}

pub(crate) async fn ensure_domain_allowed(state: &AppState, domain: &str) -> ApiResult<()> {
    if nodus_server_store::moderation::blocked_domain(state.store().pool(), domain)
        .await?
        .is_some()
    {
        return Err(ApiError::forbidden("domain is blocked"));
    }
    Ok(())
}

/// How long a newly discovered remote author may spend filling in its profile counts.
///
/// A reply or boost author first seen during ingest gets its follower/following totals
/// now instead of waiting for somebody to open its profile; the budget bounds the one
/// actor document plus the collections it points at.
const DISCOVERY_PROFILE_BUDGET: std::time::Duration = std::time::Duration::from_secs(4);

pub(crate) async fn ensure_remote_actor(
    state: &AppState,
    actor_url: &str,
) -> ApiResult<AccountRow> {
    ensure_remote_actor_inner(state, actor_url, ActorFetchBudget::Unguarded).await
}

/// Request-triggered actor resolution: charged to the outbound fetch budget.
///
/// Inbound activity processing keeps the unguarded entry point so a crawler exhausting
/// the request-triggered budget cannot stop inbox delivery or signature verification from
/// resolving an actor it needs.
pub(crate) async fn ensure_remote_actor_guarded(
    state: &AppState,
    actor_url: &str,
) -> ApiResult<AccountRow> {
    ensure_remote_actor_inner(state, actor_url, ActorFetchBudget::Immediate).await
}

/// Detached backfill actor resolution: waits up to `wait` for an outbound host token.
pub(crate) async fn ensure_remote_actor_waiting(
    state: &AppState,
    actor_url: &str,
    wait: Duration,
) -> ApiResult<AccountRow> {
    ensure_remote_actor_inner(state, actor_url, ActorFetchBudget::Wait(wait)).await
}

#[derive(Debug, Clone, Copy)]
enum ActorFetchBudget {
    Unguarded,
    Immediate,
    Wait(Duration),
}

async fn ensure_remote_actor_inner(
    state: &AppState,
    actor_url: &str,
    budget: ActorFetchBudget,
) -> ApiResult<AccountRow> {
    let parsed = validate_remote_url(actor_url)
        .map_err(|_| ApiError::unprocessable("actor URL must be a public HTTPS URL"))?;
    let domain = parsed
        .host_str()
        .ok_or_else(|| ApiError::unprocessable("actor URL has no host"))?;
    ensure_domain_allowed(state, domain).await?;
    if let Some(row) = accounts::by_uri(state.store().pool(), actor_url).await? {
        return Ok(row);
    }
    let row = match budget {
        ActorFetchBudget::Unguarded => fetch_remote_actor(state, actor_url, domain).await?,
        ActorFetchBudget::Immediate | ActorFetchBudget::Wait(_) => {
            let host = domain.to_ascii_lowercase();
            let permit = match budget {
                ActorFetchBudget::Wait(wait) => {
                    state.remote_budget().acquire_wait(&host, wait).await
                }
                _ => state.remote_budget().acquire(&host).await,
            };
            let Some(_permit) = permit else {
                return Err(ApiError::local_refusal(
                    StatusCode::UNPROCESSABLE_ENTITY,
                    "That account's instance could not be reached right now.",
                ));
            };
            // The permit covers the actor document fetch only; the profile refresh below
            // takes its own slot and must not nest inside this one.
            fetch_remote_actor(state, actor_url, domain).await?
        }
    };
    // A new reply/boost author arrives with its actor document only, which has no
    // follower or post totals. Reading its profile backfill here means the thread it
    // lands in already carries accurate counts; a failed read is recorded by the
    // backfill and retried on the normal schedule.
    let budget = crate::backfill::Budget::start(DISCOVERY_PROFILE_BUDGET);
    crate::backfill::refresh_metadata_within(state, row, &budget).await
}

async fn fetch_remote_actor(
    state: &AppState,
    actor_url: &str,
    domain: &str,
) -> ApiResult<AccountRow> {
    let actor = fetch_remote_actor_document(state, actor_url).await?;
    upsert_remote_actor(state, actor_url, domain, &actor).await
}

/// Reads an actor document and binds its id to the URL it was requested from.
async fn fetch_remote_actor_document(state: &AppState, actor_url: &str) -> ApiResult<Actor> {
    let actor = state
        .fediverse_client()
        .actor_url(actor_url)
        .await
        .map_err(|error| ApiError::unprocessable(error.to_string()))?;
    if actor.id != actor_url {
        return Err(ApiError::unprocessable(
            "actor document id does not match requested actor URL",
        ));
    }
    Ok(actor)
}

/// Whether an inbound document may name this URL.
///
/// Federation is `https` because a peer's identity is the origin its signature is checked
/// against: plain http lets anyone on the path rewrite the key document and then vouch
/// for themselves. A lab peer in development mode has no certificate, so the same escape
/// hatch the outbound client uses must apply on the way in as well: an `http` URL is
/// accepted only when its host is named in `NODUS_ALLOW_INSECURE_PEERS`, the single
/// definition of "this host may be plain http in this deployment". Nothing else widens:
/// the private-address rule below still rejects a named host that is an address literal or
/// an internal name, so the operator's cost is exactly the readability and modifiability
/// of traffic to that host.
pub(crate) fn validate_remote_url(raw: &str) -> ApiResult<url::Url> {
    let parsed = url::Url::parse(raw).map_err(|_| ApiError::unprocessable("URL must be valid"))?;
    if !parsed.username().is_empty() || parsed.password().is_some() {
        return Err(ApiError::unprocessable("URL must be a public HTTPS URL"));
    }
    // `scheme_allowed` accepts `https` for everyone and `http` only for a named host; with
    // the variable unset this is the previous `scheme == "https"` check exactly.
    let host = parsed.host_str().unwrap_or_default().to_ascii_lowercase();
    if !crate::remote::scheme_allowed(parsed.scheme(), &host) {
        return Err(ApiError::unprocessable("URL must be a public HTTPS URL"));
    }
    match parsed.host() {
        Some(ref host) if check_url_host(host) => Ok(parsed),
        _ => Err(ApiError::unprocessable(
            "URL host is not a publicly routable destination",
        )),
    }
}

pub(crate) fn same_origin(left: &str, right: &str) -> bool {
    let (Ok(a), Ok(b)) = (url::Url::parse(left), url::Url::parse(right)) else {
        return false;
    };
    a.origin().is_tuple() && a.origin() == b.origin()
}

fn check_url_host(host: &url::Host<&str>) -> bool {
    match host {
        url::Host::Domain(domain) => !is_disallowed_domain(domain),
        url::Host::Ipv4(v4) => !is_disallowed_ipv4(*v4),
        url::Host::Ipv6(v6) => !is_disallowed_ipv6(*v6),
    }
}

fn is_disallowed_domain(domain: &str) -> bool {
    let d = domain.trim().trim_end_matches('.').to_ascii_lowercase();
    if d.is_empty() {
        return true;
    }
    ["localhost", "local", "internal", "localdomain", "home.arpa"]
        .iter()
        .any(|reserved| {
            d == *reserved
                || d.strip_suffix(reserved)
                    .is_some_and(|prefix| prefix.ends_with('.'))
        })
}

pub(crate) fn is_disallowed_ipv4(v4: Ipv4Addr) -> bool {
    let octets = v4.octets();
    v4.is_loopback()
        || v4.is_private()
        || v4.is_link_local()
        || v4.is_unspecified()
        || v4.is_broadcast()
        || v4.is_multicast()
        || octets[0] == 0
        || (octets[0] == 100 && (octets[1] & 0xc0) == 64)
        || (octets[0] == 192 && octets[1] == 0 && octets[2] == 0)
        || (octets[0] == 192 && octets[1] == 0 && octets[2] == 2)
        || (octets[0] == 198 && (octets[1] & 0xfe) == 18)
        || (octets[0] == 198 && octets[1] == 51 && octets[2] == 100)
        || (octets[0] == 203 && octets[1] == 0 && octets[2] == 113)
        || octets[0] >= 240
}

pub(crate) fn is_disallowed_ipv6(v6: Ipv6Addr) -> bool {
    if let Some(v4) = v6.to_ipv4() {
        if is_disallowed_ipv4(v4) {
            return true;
        }
    }
    let segments = v6.segments();
    if segments[0] == 0x0064
        && segments[1] == 0xff9b
        && segments[2] == 0
        && segments[3] == 0
        && segments[4] == 0
        && segments[5] == 0
    {
        let octets = v6.octets();
        let v4 = Ipv4Addr::new(octets[12], octets[13], octets[14], octets[15]);
        if is_disallowed_ipv4(v4) {
            return true;
        }
    }
    v6.is_loopback()
        || v6.is_unspecified()
        || v6.is_multicast()
        || (segments[0] & 0xfe00) == 0xfc00
        || (segments[0] & 0xffc0) == 0xfe80
        || (segments[0] == 0x2001 && segments[1] == 0x0db8)
        || segments[0] == 0x0100
}

/// What a peer told us about who may read their note.
///
/// Reading the addressing rather than guessing keeps a direct message private on our side
/// too: a post stored as public would be served to anybody who asks for the thread.
fn addressed(to: &[String], cc: &[String]) -> &'static str {
    let public = "https://www.w3.org/ns/activitystreams#Public";
    let has = |list: &[String]| list.iter().any(|value| value == public);
    match (has(to), has(cc)) {
        (true, _) => "public",
        (false, true) => "unlisted",
        _ => {
            if to.iter().any(|value| value.ends_with("/followers")) {
                "private"
            } else {
                "direct"
            }
        }
    }
}

async fn upsert_remote_actor(
    state: &AppState,
    actor_url: &str,
    domain: &str,
    actor: &Actor,
) -> ApiResult<AccountRow> {
    let display_name = crate::html::escape_text(&actor.name);
    let note = crate::html::sanitize_html(&actor.summary);
    let row = accounts::upsert_remote(
        state.store().pool(),
        &accounts::RemoteAccount {
            uri: actor_url,
            username: &actor.username,
            domain,
            display_name: &display_name,
            note: &note,
            avatar_url: actor.avatar.as_deref(),
            header_url: actor.header.as_deref(),
            inbox_url: actor
                .inbox
                .as_deref()
                .filter(|url| validate_remote_url(url).is_ok()),
            shared_inbox_url: actor
                .shared_inbox
                .as_deref()
                .filter(|url| validate_remote_url(url).is_ok()),
            public_key_pem: actor.public_key_pem.as_deref(),
            locked: actor.manually_approves_followers,
            bot: actor.kind == "Service" || actor.kind == "Application",
        },
    )
    .await?;
    let emojis = crate::emoji::stored(&crate::emoji::from_tags(actor.extra.get("tag")));
    let row = accounts::set_emojis(state.store().pool(), actor_url, &emojis)
        .await?
        .unwrap_or(row);
    let row = if let Some(roles) = crate::roles::from_actor_extra(&actor.extra) {
        let mut roles = roles;
        crate::roles::apply_cached_icon_blurhashes(&mut roles);
        let roles = crate::roles::stored(&roles);
        accounts::set_roles(state.store().pool(), actor_url, &roles)
            .await?
            .unwrap_or(row)
    } else {
        row
    };
    let row = if let Some(decorations) = crate::roles::from_actor_extra_decorations(&actor.extra) {
        let decorations = crate::roles::stored_decorations(&decorations);
        accounts::set_avatar_decorations(state.store().pool(), actor_url, &decorations)
            .await?
            .unwrap_or(row)
    } else {
        row
    };
    let saved = accounts::set_also_known_as(state.store().pool(), actor_url, &also_known_as(actor))
        .await?
        .unwrap_or(row);
    crate::federated_media::spawn_account_asset_federation(state.clone(), saved.clone());
    Ok(saved)
}

async fn local_target(state: &AppState, actor_url: &str) -> ApiResult<Option<AccountRow>> {
    let host = url::Url::parse(actor_url)
        .ok()
        .and_then(|url| url.host_str().map(str::to_owned));
    if host.as_deref() != Some(state.instance().domain.as_str()) {
        return Ok(None);
    }
    let username = actor_url.rsplit('/').next().unwrap_or_default();
    accounts::local_by_username(state.store().pool(), username)
        .await
        .map_err(Into::into)
}

async fn follow_local(
    state: &AppState,
    remote: &AccountRow,
    target: &str,
    follow_id: Option<&str>,
) -> ApiResult<()> {
    let Some(local) = local_target(state, target).await? else {
        return Ok(());
    };
    nodus_server_store::social::follow(state.store().pool(), &remote.id, &local.id, true, false)
        .await?;
    nodus_server_store::social::notify(state.store().pool(), &local.id, "follow", &remote.id, None)
        .await?;
    // An unlocked account has already accepted: the remote server is waiting for the
    // answer, and until it arrives the follow is stuck at "requested" on their side.
    if !local.locked {
        crate::outbox::deliver_follow_response(state, &local.id, &remote.id, true, follow_id).await;
    }
    Ok(())
}

/// The glyph a `Like` without a glyph of its own is stored as.
///
/// The local reaction path stores an unspecified reaction as the favourite star, so a
/// peer favourite and a local one read back identically in every reaction listing.
const FAVOURITE_REACTION: &str = "⭐";

/// The custom glyph an activity carries, if it carries one at all.
fn reaction_content(activity: &Activity) -> Option<&str> {
    activity.extra.get("content").and_then(Value::as_str)
}

/// The local status an activity names.
///
/// A post this instance minted is stored without a canonical `uri`; it is identified by
/// the URL `status_url` serves for it, so a peer that read it here addresses it by that.
async fn reaction_status(state: &AppState, target: &str) -> ApiResult<Option<StatusRow>> {
    let pool = state.store().pool();
    if let Some(row) = statuses::by_uri(pool, target).await? {
        return Ok(Some(row));
    }
    let Some(id) = target
        .strip_prefix(&state.instance().url("/statuses/"))
        .filter(|id| !id.is_empty() && !id.contains('/'))
    else {
        return Ok(None);
    };
    statuses::by_id(pool, id).await.map_err(Into::into)
}

/// The glyph to store, validated exactly as the local reaction endpoints validate it.
fn reaction_glyph(content: Option<&str>) -> ApiResult<String> {
    match content {
        Some(content) => nodus_server_sdk::misskey::Reaction::parse(content)
            .map(|reaction| reaction.as_str().to_owned())
            .map_err(|error| ApiError::unprocessable(error.to_string())),
        None => Ok(FAVOURITE_REACTION.to_owned()),
    }
}

async fn react_local(
    state: &AppState,
    remote: &AccountRow,
    target: &str,
    content: Option<&str>,
) -> ApiResult<()> {
    let Some(row) = reaction_status(state, target).await? else {
        return Ok(());
    };
    // Only a post this instance minted can be reacted to here: a remote post's reactions
    // are the other server's business, and they are read from its own payload.
    if !row.local {
        return Ok(());
    }
    // The actor may only react to a post it could open: the same rule that decides whether
    // the post is served to it in a timeline.
    if !crate::statuses::can_view_for_viewer(state, Some(&remote.id), &row).await? {
        return Ok(());
    }
    let glyph = reaction_glyph(content)?;
    // One account holds one reaction, so a second, different glyph replaces the first —
    // the same rule `reactions/create` follows.
    statuses::set_reaction(state.store().pool(), &row.id, &remote.id, &glyph).await?;
    crate::federated_media::refresh_status_reaction_emoji_refs(state, &row.id).await;
    // Both a Like and an EmojiReact are favourites; the store notifies the author on the
    // row it actually inserted, so a retried reaction tells the author once.
    nodus_server_store::social::favourite(state.store().pool(), &remote.id, &row.id).await?;
    Ok(())
}

async fn undo_local(state: &AppState, remote: &AccountRow, activity: &Activity) -> ApiResult<()> {
    match &activity.object {
        ActivityObject::Activity(inner) => {
            if inner.actor != activity.actor {
                return Err(ApiError::forbidden(
                    "undo actor does not match inner activity actor",
                ));
            }
            match inner.kind {
                ActivityKind::Follow => {
                    if let Some(target) = activity_target_id(inner) {
                        unfollow_local(state, remote, target).await?;
                    }
                }
                ActivityKind::Like | ActivityKind::EmojiReact => {
                    if let Some(target) = activity_target_id(inner) {
                        undo_reaction(state, remote, target).await?;
                    }
                }
                ActivityKind::Announce => {
                    if let Some(target) = activity_target_id(inner) {
                        undo_announce(state, remote, target).await?;
                    }
                }
                _ => {}
            }
        }
        // The SDK does not know `EmojiReact`, so an Undo of one arrives with a bare object
        // document rather than an embedded activity.
        ActivityObject::Value(value)
            if value.get("type").and_then(Value::as_str) == Some("EmojiReact") =>
        {
            if let Some(target) = value.get("object").and_then(Value::as_str) {
                undo_reaction(state, remote, target).await?;
            }
        }
        // A bare id is the older `Undo(Follow)` shape. Nothing else is retracted here.
        _ => {
            if let Some(target) = activity_target_id(activity) {
                unfollow_local(state, remote, target).await?;
            }
        }
    }
    Ok(())
}

async fn undo_reaction(state: &AppState, remote: &AccountRow, target: &str) -> ApiResult<()> {
    let Some(row) = reaction_status(state, target).await? else {
        return Ok(());
    };
    if !row.local {
        return Ok(());
    }
    // Retracting needs no visibility check: an actor whose post is gone from its view
    // still gets its own row removed, exactly as the local reaction path allows.
    statuses::remove_reaction(state.store().pool(), &row.id, &remote.id).await?;
    crate::federated_media::refresh_status_reaction_emoji_refs(state, &row.id).await;
    nodus_server_store::social::unfavourite(state.store().pool(), &remote.id, &row.id).await?;
    Ok(())
}

async fn undo_announce(state: &AppState, remote: &AccountRow, target: &str) -> ApiResult<()> {
    let pool = state.store().pool();
    let Some(row) = statuses::by_uri(pool, target).await? else {
        return Ok(());
    };
    if let Some((_, boosts)) = statuses::unreblog(pool, &remote.id, &row.id).await? {
        for boost_id in &boosts {
            crate::home::hide(state, &remote.id, boost_id).await;
        }
    }
    Ok(())
}

async fn boost_local(
    state: &AppState,
    remote: &AccountRow,
    target: &str,
    activity_id: Option<&str>,
    published: Option<&str>,
) -> ApiResult<()> {
    let Some(row) = nodus_server_store::statuses::by_uri(state.store().pool(), target).await?
    else {
        return Ok(());
    };
    let wrapper_uri = crate::backfill::boost_uri(activity_id);
    if !row.local {
        let published_at = published
            .and_then(|raw| chrono::DateTime::parse_from_rfc3339(raw).ok())
            .map(|dt| dt.with_timezone(&chrono::Utc));
        nodus_server_store::boosts::record_edge(
            state.store().pool(),
            &row.id,
            &remote.id,
            None,
            wrapper_uri,
            false,
            published_at,
        )
        .await?;
        return Ok(());
    }
    let actor_uri = remote.uri.as_deref().unwrap_or(&remote.id);
    let id = crate::backfill::boost_id(activity_id, actor_uri, target, published);
    nodus_server_store::statuses::reblog_with_id(
        state.store().pool(),
        &remote.id,
        &row.id,
        &id,
        wrapper_uri,
    )
    .await?;
    nodus_server_store::social::notify(
        state.store().pool(),
        &row.account_id,
        "reblog",
        &remote.id,
        Some(&row.id),
    )
    .await?;
    Ok(())
}

async fn unfollow_local(state: &AppState, remote: &AccountRow, target: &str) -> ApiResult<()> {
    if let Some(local) = local_target(state, target).await? {
        nodus_server_store::social::unfollow(state.store().pool(), &remote.id, &local.id).await?;
    }
    Ok(())
}

/// Whether an ingest is live delivery/stream traffic or historical post backfill.
///
/// Historical backfill stores attachment metadata so profiles render and the media
/// filter works, but defers media byte federation until the status is actually viewed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum IngestMode {
    Live,
    Backfill,
}

pub(crate) async fn ingest_note(
    state: &AppState,
    remote: &AccountRow,
    value: &Value,
) -> ApiResult<()> {
    let signer = crate::backfill::signer(state).await;
    let budget = crate::backfill::Budget::start(crate::quote::INBOUND_QUOTE_BUDGET);
    let fetch = crate::quote::QuoteFetch::Follow {
        signer: signer.as_ref(),
        budget: &budget,
    };
    ingest_note_with_id(state, remote, value, None, fetch).await
}

/// The same ingest under an id the caller chose.
///
/// The remote-profile and thread backfill pass one: a profile page orders by id, so a note
/// fetched months late belongs at the time it was published rather than above everything
/// already stored. A `None` here still derives the same deterministic id from the note's
/// canonical URI and `published` time, so an inbound delivery and a backfill agree.
pub(crate) async fn ingest_note_with_id(
    state: &AppState,
    remote: &AccountRow,
    value: &Value,
    id: Option<&str>,
    quote_fetch: crate::quote::QuoteFetch<'_>,
) -> ApiResult<()> {
    ingest_note_document(state, remote, value, id, quote_fetch, IngestMode::Live).await
}

/// Historical backfill ingest: store metadata now, fetch media only on demand.
pub(crate) async fn ingest_note_backfill(
    state: &AppState,
    remote: &AccountRow,
    value: &Value,
    id: Option<&str>,
    quote_fetch: crate::quote::QuoteFetch<'_>,
) -> ApiResult<()> {
    ingest_note_document(state, remote, value, id, quote_fetch, IngestMode::Backfill).await
}

/// Stores a fetched quoted note without following its own quote, capping quote ingestion
/// at one level.
pub(crate) async fn ingest_quoted_note(
    state: &AppState,
    remote: &AccountRow,
    value: &Value,
) -> ApiResult<()> {
    Box::pin(ingest_note_document(
        state,
        remote,
        value,
        None,
        crate::quote::QuoteFetch::LocalOnly,
        IngestMode::Live,
    ))
    .await
}

async fn ingest_note_document(
    state: &AppState,
    remote: &AccountRow,
    value: &Value,
    id: Option<&str>,
    quote_fetch: crate::quote::QuoteFetch<'_>,
    mode: IngestMode,
) -> ApiResult<()> {
    let note =
        Note::from_json(value).map_err(|error| ApiError::unprocessable(error.to_string()))?;
    let actor_uri = remote
        .uri
        .as_deref()
        .ok_or_else(|| ApiError::unprocessable("remote actor has no URI"))?;
    ensure_note_from_actor(state, remote, &note, actor_uri).await?;
    if let Some(uri) = note.in_reply_to.as_deref() {
        match crate::poll_votes::consume_reply(state, remote, uri).await? {
            crate::poll_votes::VoteReply::NotAVote => {}
            crate::poll_votes::VoteReply::Counted { counted } => {
                tracing::debug!(
                    note = %note.id,
                    actor = %remote.id,
                    counted,
                    "received a federated poll vote"
                );
                return Ok(());
            }
            crate::poll_votes::VoteReply::Refused(refusal) => {
                tracing::info!(
                    note = %note.id,
                    actor = %remote.id,
                    reason = refusal.reason(),
                    "refused a federated poll vote"
                );
                return Ok(());
            }
        }
    }
    let parent = match &note.in_reply_to {
        Some(uri) => statuses::by_uri(state.store().pool(), uri).await?,
        None => None,
    };
    // Keep the stored timestamp usable even when a peer omits `published` or sends a bad
    // future clock: the deterministic id places an unusable time at the epoch, and the row
    // must not sort at 1970 or pin itself above newer posts because of that.
    let now = chrono::Utc::now();
    let created_at = chrono::DateTime::parse_from_rfc3339(&note.published)
        .map(|date| date.with_timezone(&chrono::Utc))
        .ok()
        .filter(|at| *at <= now + chrono::Duration::days(1))
        .unwrap_or(now);
    let quote = crate::quote::quote_uri(value);
    let (content, content_html) = note_content(&note, quote.as_deref());
    let spoiler_text = crate::html::escape_text(&note.summary);
    let status_sensitive = note.sensitive || !note.summary.trim().is_empty();
    let stored_sensitive = status_sensitive || all_attachments_sensitive(value);
    let derived = crate::backfill::published_id(&note.id, Some(&note.published));
    let language = note_language(&note);
    let row = statuses::upsert_remote_with_details(
        state.store().pool(),
        &statuses::NewRemoteStatus {
            id: id.unwrap_or(&derived),
            account_id: &remote.id,
            uri: &note.id,
            content: &content,
            content_html: &content_html,
            spoiler_text: &spoiler_text,
            sensitive: stored_sensitive,
            visibility: addressed(&note.to, &note.cc),
            language: language.as_deref(),
            in_reply_to_id: parent.as_ref().map(|row| row.id.as_str()),
            in_reply_to_account_id: parent.as_ref().map(|row| row.account_id.as_str()),
            created_at,
        },
        &note_details(&note),
    )
    .await?;
    record_inline_counts(state, value, &row.id).await?;
    store_note_extras(state, remote, &note, value, status_sensitive, &row, mode).await?;
    store_note_poll(state, value, &row).await?;
    crate::quote::apply(state, &row, quote.as_deref(), quote_fetch).await?;
    crate::home::fan_out(state, &row).await;
    Ok(())
}

/// Records whatever counters a delivered note carried, without a network read.
///
/// Most servers publish at least the reply total on the note itself; keeping it now means
/// a timeline or profile list is not left at `0` while the status waits for its first
/// individual read to fetch the rest.
async fn record_inline_counts(state: &AppState, value: &Value, status_id: &str) -> ApiResult<()> {
    let counts = crate::remote_counts::inline_counts(value);
    if counts.is_empty() {
        return Ok(());
    }
    nodus_server_store::remote_counts::record_inline(state.store().pool(), status_id, &counts)
        .await?;
    Ok(())
}

/// Checks that a note really is the sending actor's, and that no other account already
/// owns the URI.
async fn ensure_note_from_actor(
    state: &AppState,
    remote: &AccountRow,
    note: &Note,
    actor_uri: &str,
) -> ApiResult<()> {
    if validate_remote_url(&note.id).is_err() || !same_origin(&note.id, actor_uri) {
        return Err(ApiError::forbidden(
            "note id does not belong to actor origin",
        ));
    }
    if let Some(attributed_to) = note.attributed_to.as_deref() {
        if attributed_to != actor_uri {
            return Err(ApiError::forbidden(
                "note attributedTo does not match actor",
            ));
        }
    }
    if let Some(existing) = statuses::by_uri(state.store().pool(), &note.id).await? {
        if existing.account_id != remote.id {
            return Err(ApiError::forbidden(
                "cannot overwrite status owned by another actor",
            ));
        }
    }
    Ok(())
}

/// Whether a URL carries a `sensitive=true` query parameter.
pub(crate) fn url_has_sensitive_param(raw: &str) -> bool {
    url::Url::parse(raw).is_ok_and(|parsed| {
        parsed
            .query_pairs()
            .any(|(key, value)| key == "sensitive" && value.eq_ignore_ascii_case("true"))
    })
}

fn attachment_items(value: &Value) -> &[Value] {
    match value.get("attachment") {
        Some(Value::Array(items)) => items.as_slice(),
        Some(single @ Value::Object(_)) => std::slice::from_ref(single),
        _ => &[],
    }
}

fn attachment_url(item: &Value) -> Option<&str> {
    match item.get("url") {
        Some(Value::String(raw)) => Some(raw.as_str()),
        Some(Value::Object(map)) => map.get("href").and_then(Value::as_str),
        _ => None,
    }
}

fn attachment_item_sensitive(item: &Value) -> bool {
    if item.get("sensitive").and_then(Value::as_bool) == Some(true)
        || item.get("isSensitive").and_then(Value::as_bool) == Some(true)
    {
        return true;
    }
    attachment_url(item).is_some_and(url_has_sensitive_param)
}

/// Whether any attachment in an ActivityPub note document marks itself sensitive.
#[cfg(test)]
pub(crate) fn any_attachment_sensitive(value: &Value) -> bool {
    attachment_items(value)
        .iter()
        .any(attachment_item_sensitive)
}

/// Whether every attachment in an ActivityPub note document marks itself sensitive.
pub(crate) fn all_attachments_sensitive(value: &Value) -> bool {
    let items = attachment_items(value);
    !items.is_empty() && items.iter().all(attachment_item_sensitive)
}

fn raw_attachment_sensitive(value: &Value, url: &str) -> bool {
    if url_has_sensitive_param(url) {
        return true;
    }
    attachment_items(value)
        .iter()
        .find(|item| attachment_url(item) == Some(url))
        .is_some_and(attachment_item_sensitive)
}

/// Keeps the parts of an ingested note that live outside the status row: who it mentions,
/// its hashtags, its custom emoji and its media.
async fn store_note_extras(
    state: &AppState,
    remote: &AccountRow,
    note: &Note,
    value: &Value,
    sensitive: bool,
    row: &StatusRow,
    mode: IngestMode,
) -> ApiResult<()> {
    replace_note_references(state, note, row).await?;
    let attachments = remote_attachments(note, value);
    let has_attachments = !attachments.is_empty();
    media::replace_remote(
        state.store().pool(),
        &row.id,
        &remote.id,
        sensitive,
        &attachments,
    )
    .await?;
    if mode == IngestMode::Backfill {
        // Historical backfill keeps the attachment metadata (rendering / only_media)
        // but defers media byte federation until the status is actually viewed.
        let _ = media::defer_remote_previews(state.store().pool(), &row.id).await?;
    }
    screen_note(state, remote, row, mode).await;
    if has_attachments && mode == IngestMode::Live {
        crate::media_preview::enqueue_status(state.clone(), row.id.clone(), remote.domain.clone());
    }
    Ok(())
}

/// Replaces the mentions, hashtags and custom emoji stored for one note.
async fn replace_note_references(state: &AppState, note: &Note, row: &StatusRow) -> ApiResult<()> {
    let pool = state.store().pool();
    let mut mentions = Vec::new();
    for mention in &note.mentions {
        if let Some(account) = accounts::by_uri(pool, &mention.href).await? {
            mentions.push(account.id);
        } else {
            tracing::debug!(mention = %mention, "mentioned actor is unknown");
        }
    }
    mentions.sort();
    mentions.dedup();
    statuses::replace_mentions(pool, &row.id, &mentions).await?;
    statuses::replace_tags(pool, &row.id, &hashtags_of(note)).await?;
    // A fallback API document carries no local emoji map; never let that incomplete view
    // erase emoji already resolved and stored for the status. New rows win on conflict.
    let mut emojis = emojis_of(note);
    for existing in statuses::emojis_of(pool, &row.id).await.unwrap_or_default() {
        if !emojis
            .iter()
            .any(|emoji| emoji.shortcode == existing.shortcode)
        {
            emojis.push(existing);
        }
    }
    statuses::replace_emojis(pool, &row.id, &emojis).await?;
    {
        let state = state.clone();
        let owner_account_id = row.account_id.clone();
        let status_id = row.id.clone();
        tokio::spawn(async move {
            crate::federated_media::federate_status_emoji_urls(
                &state,
                &owner_account_id,
                &status_id,
            )
            .await;
        });
    }
    Ok(())
}

/// Runs the instance's checks over a stored note and its media.
async fn screen_note(state: &AppState, remote: &AccountRow, row: &StatusRow, mode: IngestMode) {
    let pool = state.store().pool();
    // Historical backfill must not fetch media bytes just to screen a post nobody opened.
    // Text rules still run; media screening happens on demand with the media bytes.
    if mode == IngestMode::Backfill {
        crate::rulewatch::screen(pool, "inbound", &row.id, &remote.id, &row.content).await;
        return;
    }
    // The attachments are ours to judge now that they are stored. This is the check site:
    // `screen_status` looks only at `remote` rows, so an upload by one of our own accounts
    // is never quarantined — it was accepted under this instance's rules and its author can
    // answer for it. A failed check must not fail the ingest: the post is already here, and
    // the alternative to a missed match is a delivery the peer will retry forever.
    //
    // A paused domain is the one exception: the attachments are recorded but never fetched,
    // because the pause says this peer's media is not to be pulled right now. That is
    // distinct from `instance_block`'s `reject_media`, which refuses the rows outright.
    let paused = match remote.domain.as_deref() {
        Some(domain) => nodus_server_store::pauses::in_force(pool, domain)
            .await
            .unwrap_or(false),
        None => false,
    };
    if paused {
        tracing::debug!(status = %row.id, domain = ?remote.domain, "not fetching media from a paused domain");
    } else if let Err(error) = crate::guard::screen_status_with(state, &row.id, &remote.id).await {
        tracing::warn!(status = %row.id, %error, "inbound media check could not run");
    }
    // Now the instance's rules read the post. Inbound scope: the author is somebody
    // else's account, so a `local` rule is not about them.
    crate::rulewatch::screen(pool, "inbound", &row.id, &remote.id, &row.content).await;
}

/// Updates the stored attachments of `row` in place from a parsed note.
///
/// Backfill cannot re-run the full ingest without minting a new row, and deleting the
/// old media rows would lose ids and moderation state. Each attachment is matched by URL
/// so only the fields the peer re-published move.
async fn refresh_note_media(
    state: &AppState,
    domain: Option<&str>,
    note: &Note,
    value: &Value,
    sensitive: bool,
    row: &StatusRow,
    mode: IngestMode,
) -> ApiResult<()> {
    let attachments = remote_attachments(note, value);
    if attachments.is_empty() {
        return Ok(());
    }
    media::update_remote_metadata(state.store().pool(), &row.id, sensitive, &attachments).await?;
    if mode == IngestMode::Backfill {
        media::defer_remote_previews(state.store().pool(), &row.id).await?;
    } else {
        crate::media_preview::enqueue_status(
            state.clone(),
            row.id.clone(),
            domain.map(str::to_owned),
        );
    }
    Ok(())
}

/// Refreshes an already stored remote note in place from a fresh outbox document.
///
/// Backfill revisits rows stored before newer ingest rules existed, so the row is
/// re-derived from the peer's document while keeping its id and `created_at`: text and
/// edit history only move when the content really changed, media rows are updated per
/// URL, and the `quote` relation is re-applied or removed with the note's current field.
#[cfg(test)]
pub(crate) async fn refresh_note(
    state: &AppState,
    remote: &AccountRow,
    value: &Value,
    quote_fetch: crate::quote::QuoteFetch<'_>,
) -> ApiResult<()> {
    refresh_note_in_mode(state, remote, value, quote_fetch, IngestMode::Live).await
}

/// Refresh an existing remote note with the ingest mode its caller is running in.
pub(crate) async fn refresh_note_in_mode(
    state: &AppState,
    remote: &AccountRow,
    value: &Value,
    quote_fetch: crate::quote::QuoteFetch<'_>,
    mode: IngestMode,
) -> ApiResult<()> {
    let note =
        Note::from_json(value).map_err(|error| ApiError::unprocessable(error.to_string()))?;
    let actor_uri = remote
        .uri
        .as_deref()
        .ok_or_else(|| ApiError::unprocessable("remote actor has no URI"))?;
    ensure_note_from_actor(state, remote, &note, actor_uri).await?;
    let pool = state.store().pool();
    let Some(existing) = statuses::by_uri(pool, &note.id).await? else {
        return Ok(());
    };
    let quote = crate::quote::quote_uri(value);
    let (content, content_html) = note_content(&note, quote.as_deref());
    let spoiler_text = crate::html::escape_text(&note.summary);
    let status_sensitive = note.sensitive || !note.summary.trim().is_empty();
    let stored_sensitive = status_sensitive || all_attachments_sensitive(value);
    let visibility = (value.get("to").is_some() || value.get("cc").is_some())
        .then(|| addressed(&note.to, &note.cc));
    let details = note_details(&note);
    let details_changed = existing.place.as_ref().map(|SqlJson(place)| place)
        != details.place.as_ref()
        || existing.event_start_time != details.event.as_ref().map(|event| event.start_time)
        || existing.event_end_time != details.event.as_ref().and_then(|event| event.end_time);
    let language = note_language(&note);
    let language_changed =
        language.is_some() && existing.language.as_deref() != language.as_deref();
    let content_changed = existing.content != content
        || existing.content_html != content_html
        || existing.spoiler_text != spoiler_text
        || existing.sensitive != stored_sensitive
        || visibility.is_some_and(|visibility| existing.visibility != visibility)
        || details_changed
        || language_changed;
    let row = if content_changed {
        statuses::update_remote_content_with_details(
            pool,
            &note.id,
            &remote.id,
            &content,
            &content_html,
            &spoiler_text,
            stored_sensitive,
            visibility,
            language.as_deref(),
            &details,
        )
        .await?
        .unwrap_or(existing)
    } else {
        existing
    };
    record_inline_counts(state, value, &row.id).await?;
    replace_note_references(state, &note, &row).await?;
    refresh_note_media(
        state,
        remote.domain.as_deref(),
        &note,
        value,
        status_sensitive,
        &row,
        mode,
    )
    .await?;
    screen_note(state, remote, &row, mode).await;
    crate::quote::apply(state, &row, quote.as_deref(), quote_fetch).await?;
    statuses::touch(pool, &row.id).await?;
    Ok(())
}

fn hashtags_of(note: &Note) -> Vec<String> {
    let Some(Value::Array(tags)) = note.extra.get("tag") else {
        return Vec::new();
    };
    let mut names: Vec<String> = tags
        .iter()
        .filter(|tag| tag.get("type").and_then(Value::as_str) == Some("Hashtag"))
        .filter_map(|tag| tag.get("name").and_then(Value::as_str))
        .map(|name| name.trim_start_matches('#').to_lowercase())
        .filter(|name| !name.is_empty())
        .collect();
    names.sort();
    names.dedup();
    names
}

fn emojis_of(note: &Note) -> Vec<statuses::StatusEmoji> {
    let from_tags = crate::emoji::from_pairs(
        note.emojis
            .iter()
            .map(|emoji| (emoji.shortcode.as_str(), emoji.url.as_str())),
    );
    let from_map = crate::emoji::from_misskey_map(note.extra.get("emojis"));
    status_emoji_rows(&from_tags, &from_map)
}

/// The custom emoji rows a raw note document names, from `tag` and Misskey's `emojis` map.
pub(crate) fn status_emojis_from_document(value: &Value) -> Vec<statuses::StatusEmoji> {
    let from_tags = crate::emoji::from_tags(value.get("tag"));
    let from_map = crate::emoji::from_misskey_map(value.get("emojis"));
    status_emoji_rows(&from_tags, &from_map)
}

fn status_emoji_rows(
    from_tags: &[crate::emoji::CustomEmoji],
    from_map: &[crate::emoji::CustomEmoji],
) -> Vec<statuses::StatusEmoji> {
    crate::emoji::merge(from_tags, from_map)
        .into_iter()
        .map(|emoji| statuses::StatusEmoji {
            shortcode: emoji.shortcode,
            url: emoji.url,
        })
        .collect()
}

/// A peer's `Question`, or a `Note` that carries one as an attachment or inline options.
fn question_document(value: &Value) -> Option<&Value> {
    if matches!(document_type(value), Some("Question"))
        || value.get("oneOf").is_some()
        || value.get("anyOf").is_some()
    {
        return Some(value);
    }
    value
        .get("attachment")
        .and_then(Value::as_array)
        .and_then(|items| {
            items
                .iter()
                .find(|item| matches!(document_type(item), Some("Question")))
        })
}

struct RemotePoll {
    options: Vec<String>,
    tallies: Vec<i64>,
    multiple: bool,
    expires_at: Option<chrono::DateTime<chrono::Utc>>,
    voters_count: i64,
}

fn remote_poll_of(value: &Value) -> Option<RemotePoll> {
    let multiple = value.get("anyOf").is_some();
    let options = value
        .get("oneOf")
        .or_else(|| value.get("anyOf"))?
        .as_array()?;
    if options.is_empty() || options.len() > 4 {
        tracing::debug!(
            options = options.len(),
            "ignoring a poll this instance cannot hold"
        );
        return None;
    }
    let titles: Vec<String> = options
        .iter()
        .map(|option| {
            option
                .get("name")
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_owned()
        })
        .collect();
    let tallies: Vec<i64> = options.iter().map(poll_tally).collect();
    let voters_count = value
        .get("votersCount")
        .or_else(|| value.get("voters_count"))
        .and_then(Value::as_i64)
        .filter(|count| *count >= 0)
        .unwrap_or_else(|| tallies.iter().sum());
    let expires_at = value
        .get("endTime")
        .and_then(Value::as_str)
        .and_then(|at| chrono::DateTime::parse_from_rfc3339(at).ok())
        .map(|at| at.with_timezone(&chrono::Utc));
    Some(RemotePoll {
        options: titles,
        tallies,
        multiple,
        expires_at,
        voters_count,
    })
}

fn poll_tally(option: &Value) -> i64 {
    option
        .get("replies")
        .and_then(|replies| replies.get("totalItems"))
        .or_else(|| option.get("votes_count"))
        .or_else(|| option.get("votesCount"))
        .and_then(Value::as_i64)
        .unwrap_or(0)
        .max(0)
}

/// Stores a federated poll as the same rows a local poll uses, with the peer's counts.
async fn store_note_poll(state: &AppState, value: &Value, row: &StatusRow) -> ApiResult<()> {
    let poll = question_document(value).and_then(remote_poll_of);
    let Some(poll) = poll else {
        // The note arrives without a `Question` — a peer that withdrew its poll, or an
        // `Update` that never had one. Either way the status has no poll now, so the
        // stored one and its tallies must not outlive the document that brought them.
        polls::delete_for_status(state.store().pool(), &row.id).await?;
        return Ok(());
    };
    polls::upsert_remote(
        state.store().pool(),
        &polls::NewRemotePoll {
            status_id: &row.id,
            options: &poll.options,
            multiple: poll.multiple,
            expires_at: poll.expires_at,
            voters_count: poll.voters_count,
            tallies: &poll.tallies,
        },
    )
    .await?;
    Ok(())
}

/// The `blurhash` a peer put on an attachment.
///
/// The typed `Attachment` does not model the placeholder, so it is read back from the
/// document by URL; a peer that sends none keeps `None` rather than an empty string.
fn raw_blurhash<'a>(value: &'a Value, url: &str) -> Option<&'a str> {
    attachment_items(value)
        .iter()
        .find(|item| attachment_url(item) == Some(url))
        .and_then(|item| item.get("blurhash"))
        .and_then(Value::as_str)
        .filter(|hash| !hash.is_empty())
}

/// The media type a remote attachment may be stored under, normalized for lookup.
///
/// A peer's `mediaType` is a claim, not proof, but it is where a Misskey `Document`
/// says it is an `image/webp` rather than an opaque file. Only safe top-level families
/// are admitted; active types (`text/html`, `image/svg+xml`) and malformed values fall
/// back to the attachment kind instead.
fn usable_media_type(raw: &str) -> Option<String> {
    let base = raw.split(';').next()?.trim();
    if base.is_empty() || base.len() > 128 {
        return None;
    }
    let normalized = base.to_ascii_lowercase();
    let (family, subtype) = normalized.split_once('/')?;
    if !is_mime_token(family) || !is_mime_token(subtype) {
        return None;
    }
    let allowed = match family {
        "image" => subtype != "svg" && subtype != "svg+xml",
        "video" | "audio" => true,
        "application" => matches!(subtype, "pdf" | "octet-stream"),
        _ => false,
    };
    allowed.then_some(normalized)
}

fn is_mime_token(part: &str) -> bool {
    !part.is_empty()
        && part
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || b"!#$%&'*+-.^_`|~".contains(&byte))
}

fn remote_attachment_content_type(attachment: &Attachment) -> Option<String> {
    let fallback = match attachment.kind.as_str() {
        "Image" => "image/jpeg",
        "Video" => "video/mp4",
        "Audio" => "audio/mpeg",
        // A `Document` is a PDF or a plain file; Mastodon has no type of its own
        // for it and reports an unclassified upload as `unknown`, which the DTO
        // derives from this content type.
        "Document" => "application/octet-stream",
        _ => {
            return attachment.media_type.as_deref().and_then(usable_media_type);
        }
    };
    Some(
        attachment
            .media_type
            .as_deref()
            .and_then(usable_media_type)
            .unwrap_or_else(|| fallback.to_owned()),
    )
}

fn remote_attachments<'a>(note: &'a Note, value: &'a Value) -> Vec<media::RemoteAttachment<'a>> {
    note.attachments
        .iter()
        .filter(|attachment| validate_remote_url(&attachment.url).is_ok())
        .filter_map(|attachment| {
            let content_type = remote_attachment_content_type(attachment)?;
            Some(media::RemoteAttachment {
                url: &attachment.url,
                content_type,
                description: attachment.description.as_deref().unwrap_or_default(),
                width: attachment.width.and_then(|value| i32::try_from(value).ok()),
                height: attachment
                    .height
                    .and_then(|value| i32::try_from(value).ok()),
                blurhash: raw_blurhash(value, &attachment.url),
                sensitive: raw_attachment_sensitive(value, &attachment.url),
            })
        })
        .collect()
}

fn html_to_text(html: &str) -> String {
    let mut text = String::with_capacity(html.len());
    let mut in_tag = false;
    for ch in html.chars() {
        match ch {
            '<' => in_tag = true,
            '>' => in_tag = false,
            _ if !in_tag => text.push(ch),
            _ => {}
        }
    }
    text.trim().to_owned()
}

/// Sanitises a note body and, when the note quotes another post, removes the peer's
/// duplicate inline `RE:` link before deriving the plain-text body.
fn note_content(note: &Note, quote: Option<&str>) -> (String, String) {
    let mut content_html = crate::html::sanitize_html(&note.content);
    if quote.is_some() {
        content_html = crate::quote::strip_quote_inline(&content_html);
    }
    let content = html_to_text(&content_html);
    (content, content_html)
}

/// The text of an HTML fragment with the entities the sanitizer introduced undone.
fn html_to_plain(html: &str) -> String {
    crate::html::unescape_text(&html_to_text(html))
}

pub(crate) async fn status_activity(
    state: &AppState,
    row: &StatusRow,
    account: &AccountRow,
) -> ApiResult<Activity> {
    let (value, note) = status_object(state, row, account).await?;
    Ok(Activity::new(
        ActivityKind::Create,
        actor_url(state, account),
        ActivityObject::Value(value),
    )
    .addressed_to(note.to.clone(), note.cc.clone())
    .with_id(format!("{}/activity", note.id.trim_end_matches('/'))))
}

/// An `Update` carrying the status as it stands now.
///
/// Poll tallies move after publication, and an `Update` is how a peer hears the new
/// counts without a second sender or a second queue.
pub(crate) async fn status_update(
    state: &AppState,
    row: &StatusRow,
    account: &AccountRow,
) -> ApiResult<Activity> {
    let (value, note) = status_object(state, row, account).await?;
    Ok(Activity::new(
        ActivityKind::Update,
        actor_url(state, account),
        ActivityObject::Value(value),
    )
    .addressed_to(note.to.clone(), note.cc.clone())
    .with_id(format!(
        "{}/activity#updates/{}",
        note.id.trim_end_matches('/'),
        nodus_server_core::Id::new()
    )))
}

/// The object a `Create` or `Update` carries: a `Question` when the status has a poll,
/// otherwise the plain note.
async fn status_object(
    state: &AppState,
    row: &StatusRow,
    account: &AccountRow,
) -> ApiResult<(Value, Note)> {
    let note = note_document(state, row, account).await?;
    let sync_version = if row.visibility == "public" {
        nodus_server_store::sync::entity_version(
            state.store().pool(),
            nodus_server_sdk::sync::EntityKind::Status,
            &note.id,
        )
        .await
        .ok()
        .flatten()
    } else {
        None
    };
    let Some(poll) = polls::by_status(state.store().pool(), &row.id).await? else {
        let mut json_note = note.to_json();
        if let Some(version) = sync_version {
            if let Some(map) = json_note.as_object_mut() {
                map.insert("_nodus_sync_version".to_owned(), json!(version));
            }
        }
        return Ok((json_note, note));
    };
    let (counts, voters_count) = crate::polls::counts(state, &poll).await?;
    let mut value = note.to_json();
    let Some(map) = value.as_object_mut() else {
        return Ok((value, note));
    };
    if let Some(version) = sync_version {
        map.insert("_nodus_sync_version".to_owned(), json!(version));
    }
    map.insert("type".to_owned(), Value::String("Question".to_owned()));
    // An option needs its own id: a peer votes by replying to it, and the index in the
    // `oneOf`/`anyOf` order is the only name both sides already agree on.
    let object_id = note.id.clone();
    let options: Vec<Value> = poll
        .options
        .0
        .iter()
        .enumerate()
        .map(|(index, name)| {
            json!({
                "id": format!("{object_id}#option-{index}"),
                "type": "Note",
                "name": name,
                "replies": {
                    "type": "Collection",
                    "totalItems": counts.get(index).copied().unwrap_or(0),
                },
            })
        })
        .collect();
    map.insert(
        if poll.multiple { "anyOf" } else { "oneOf" }.to_owned(),
        Value::Array(options),
    );
    if let Some(expires_at) = poll.expires_at {
        map.insert(
            "endTime".to_owned(),
            Value::String(expires_at.to_rfc3339_opts(SecondsFormat::Secs, true)),
        );
    }
    map.insert("votersCount".to_owned(), json!(voters_count));
    Ok((value, note))
}

/// Who a note is addressed to.
///
/// A direct post is addressed to the accounts it names and to nobody else; a private one
/// reaches the author's followers. Public and unlisted posts put the public collection at
/// opposite ends of `to`/`cc`, which is how a peer tells them apart.
fn audience(visibility: &str, actor: &str, mentioned: &[String]) -> (Vec<String>, Vec<String>) {
    let public = String::from("https://www.w3.org/ns/activitystreams#Public");
    let followers = format!("{actor}/followers");
    let mentioned = mentioned.to_vec();
    match visibility {
        "public" => (
            vec![public],
            std::iter::once(followers).chain(mentioned).collect(),
        ),
        "unlisted" => (
            std::iter::once(followers)
                .chain(mentioned.clone())
                .collect(),
            vec![public],
        ),
        "private" => (vec![followers], mentioned),
        _ => (mentioned, Vec::new()),
    }
}

/// The actors named by a status, as `ActivityPub` ids.
async fn mentioned_actors(state: &AppState, row: &StatusRow) -> Vec<String> {
    let pool = state.store().pool();
    let mut actors = Vec::new();
    for id in statuses::mentions_of(pool, &row.id)
        .await
        .unwrap_or_default()
    {
        match state.store().account(&id).await {
            Ok(Some(account)) => actors.push(actor_url(state, &account)),
            Ok(None) => {}
            Err(error) => {
                tracing::warn!(%error, mention = %id, "could not read a mentioned account");
            }
        }
    }
    actors
}

async fn note_document(state: &AppState, row: &StatusRow, account: &AccountRow) -> ApiResult<Note> {
    let actor = actor_url(state, account);
    let id = status_url(state, row);
    let parent = match &row.in_reply_to_id {
        Some(parent_id) => statuses::by_id(state.store().pool(), parent_id)
            .await?
            .map(|parent| status_url(state, &parent)),
        None => None,
    };
    let mentioned = mentioned_actors(state, row).await;
    let (to, cc) = audience(row.visibility.as_str(), &actor, &mentioned);
    let media = nodus_server_store::media::by_status(state.store().pool(), &row.id).await?;
    let attachments = media
        .iter()
        .map(|media| {
            let url = media
                .remote_url
                .clone()
                .unwrap_or_else(|| state.instance().url(&format!("/media/{}", media.id)));
            Attachment {
                kind: if media.content_type.starts_with("video/") {
                    "Video".to_owned()
                } else if media.content_type.starts_with("image/") {
                    "Image".to_owned()
                } else {
                    "Document".to_owned()
                },
                url: url.clone(),
                preview_url: Some(url),
                description: (!media.description.is_empty()).then(|| media.description.clone()),
                media_type: None,
                blurhash: None,
                focal_point: None,
                width: media.width.and_then(|value| u32::try_from(value).ok()),
                height: media.height.and_then(|value| u32::try_from(value).ok()),
                extra: Map::default(),
            }
        })
        .collect();
    let mut extra = Map::new();
    if let Some(SqlJson(place)) = &row.place {
        let mut place_object = Map::new();
        place_object.insert("type".to_owned(), json!("Place"));
        place_object.insert("name".to_owned(), json!(place.name));
        if let Some(latitude) = place.latitude {
            place_object.insert("latitude".to_owned(), json!(latitude));
        }
        if let Some(longitude) = place.longitude {
            place_object.insert("longitude".to_owned(), json!(longitude));
        }
        if let Some(url) = &place.url {
            place_object.insert("url".to_owned(), json!(url));
        }
        extra.insert("location".to_owned(), Value::Object(place_object));
    }
    if let Some(start_time) = row.event_start_time {
        extra.insert(
            "startTime".to_owned(),
            json!(start_time.to_rfc3339_opts(SecondsFormat::Secs, true)),
        );
        if let Some(end_time) = row.event_end_time {
            extra.insert(
                "endTime".to_owned(),
                json!(end_time.to_rfc3339_opts(SecondsFormat::Secs, true)),
            );
        }
    }
    Ok(Note {
        id: id.clone(),
        kind: "Note".to_owned(),
        url: state
            .instance()
            .url(&format!("/@{}/{}", account.username, row.id)),
        content: row.content_html.clone(),
        published: row.created_at.to_rfc3339_opts(SecondsFormat::Secs, true),
        sensitive: crate::dto::effective_sensitive(row.sensitive, account, !media.is_empty()),
        summary: row.spoiler_text.clone(),
        attachments,
        emojis: Vec::new(),
        in_reply_to: parent,
        replies: Some(format!("{id}/replies")),
        replies_count: u64::try_from(row.replies_count).unwrap_or_default(),
        attributed_to: Some(actor),
        to,
        cc,
        mentions: mentioned
            .into_iter()
            .map(|href| Mention { href, name: None })
            .collect(),
        extra,
    })
}

/// The language a remote note declares: a top-level `language` (or Misskey's `lang`) tag,
/// or the key of `contentMap` whose text matches the note body, falling back to the first
/// usable key. Anything outside a short BCP 47 shape is ignored.
fn note_language(note: &Note) -> Option<String> {
    ["language", "lang"]
        .into_iter()
        .find_map(|key| {
            note.extra
                .get(key)
                .and_then(Value::as_str)
                .and_then(statuses::normalize_language)
        })
        .or_else(|| content_map_language(note))
}

fn content_map_language(note: &Note) -> Option<String> {
    let map = note.extra.get("contentMap")?.as_object()?;
    let mut first: Option<String> = None;
    for (tag, value) in map {
        let Some(tag) = statuses::normalize_language(tag) else {
            continue;
        };
        if value.as_str() == Some(note.content.as_str()) {
            return Some(tag);
        }
        if first.is_none() {
            first = Some(tag);
        }
    }
    first
}

/// Reads the `location`, `startTime` and `endTime` a remote note carries into the stored
/// place/event shape. Invalid pieces are ignored rather than failing the ingest.
fn note_details(note: &Note) -> StatusDetails {
    StatusDetails {
        place: note.extra.get("location").and_then(place_from_value),
        event: event_from_extra(note.extra.get("startTime"), note.extra.get("endTime")),
        group_id: None,
    }
}

fn place_from_value(value: &Value) -> Option<StatusPlace> {
    match value {
        Value::String(name) => {
            let name = name.trim();
            (!name.is_empty()).then(|| StatusPlace {
                name: name.to_owned(),
                latitude: None,
                longitude: None,
                url: None,
            })
        }
        Value::Object(map) => {
            let name = map
                .get("name")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|name| !name.is_empty())?;
            let latitude = map
                .get("latitude")
                .and_then(Value::as_f64)
                .filter(|latitude| latitude.is_finite() && (-90.0..=90.0).contains(latitude));
            let longitude = map
                .get("longitude")
                .and_then(Value::as_f64)
                .filter(|longitude| longitude.is_finite() && (-180.0..=180.0).contains(longitude));
            let url = map
                .get("url")
                .and_then(|url| match url {
                    Value::String(url) => Some(url.as_str()),
                    Value::Object(link) => link.get("href").and_then(Value::as_str),
                    _ => None,
                })
                .map(str::trim)
                .filter(|url| !url.is_empty())
                .map(ToOwned::to_owned);
            Some(StatusPlace {
                name: name.to_owned(),
                latitude,
                longitude,
                url,
            })
        }
        _ => None,
    }
}

fn event_from_extra(start: Option<&Value>, end: Option<&Value>) -> Option<EventWindow> {
    let start_time = chrono::DateTime::parse_from_rfc3339(start.and_then(Value::as_str)?.trim())
        .ok()?
        .with_timezone(&chrono::Utc);
    let end_time = end
        .and_then(Value::as_str)
        .and_then(|raw| chrono::DateTime::parse_from_rfc3339(raw.trim()).ok())
        .map(|date| date.with_timezone(&chrono::Utc))
        .filter(|end_time| *end_time >= start_time);
    Some(EventWindow {
        start_time,
        end_time,
    })
}

/// A local account has to be its own actor before it can be fetched. Keys are generated
/// once and written beside the account; a later request reuses them so the key id stays
/// stable for remote caches.
pub(crate) async fn ensure_identity(
    state: &AppState,
    account: AccountRow,
) -> ApiResult<AccountRow> {
    // A deleted tombstone that `purge_due` already erased has no keys by design; minting a
    // new pair here would write identity material back onto the erased row.
    if account.deleted_at.is_some() {
        return Err(ApiError::not_found("No such account"));
    }
    if account.uri.is_some()
        && account.public_key_pem.is_some()
        && account.private_key_pem.is_some()
    {
        return Ok(account);
    }
    let actor = state
        .instance()
        .url(&format!("/users/{}", account.username));
    let keys = ActorKeys::generate()?;
    let inbox = format!("{actor}/inbox");
    let shared = state.instance().url("/inbox");
    accounts::set_actor_identity(
        state.store().pool(),
        &account.id,
        &actor,
        &keys.public_pem,
        &keys.private_pem,
        &inbox,
        Some(&shared),
    )
    .await
    .map_err(Into::into)
}

struct ActorKeys {
    public_pem: String,
    private_pem: String,
}

impl ActorKeys {
    fn generate() -> ApiResult<Self> {
        let private = RsaPrivateKey::new(&mut OsRng, 2048).map_err(|_| {
            ApiError::new(
                StatusCode::INTERNAL_SERVER_ERROR,
                "Could not create actor key",
            )
        })?;
        let public = rsa::RsaPublicKey::from(&private);
        let private_pem = private.to_pkcs8_pem(LineEnding::LF).map_err(|_| {
            ApiError::new(
                StatusCode::INTERNAL_SERVER_ERROR,
                "Could not encode actor key",
            )
        })?;
        let public_pem = public.to_public_key_pem(LineEnding::LF).map_err(|_| {
            ApiError::new(
                StatusCode::INTERNAL_SERVER_ERROR,
                "Could not encode actor key",
            )
        })?;
        Ok(Self {
            public_pem,
            private_pem: private_pem.to_string(),
        })
    }
}

fn actor_document(state: &AppState, account: &AccountRow) -> Actor {
    let actor = actor_url(state, account);
    let mut extra = Map::default();
    if let Some(attachment) = profile_attachment(&account.fields) {
        extra.insert("attachment".to_owned(), attachment);
    }
    // Both terms are already in the shared ActivityStreams context. A peer checks the
    // target's `alsoKnownAs` before accepting a `Move`, so a local target has to publish
    // the list here; `movedTo` is the redirect the same peer reads after the move.
    if !account.also_known_as.is_empty() {
        extra.insert(
            "alsoKnownAs".to_owned(),
            serde_json::json!(account.also_known_as),
        );
    }
    if let Some(moved_to) = account.moved_to.as_deref() {
        extra.insert("movedTo".to_owned(), serde_json::json!(moved_to));
    }
    Actor {
        id: actor.clone(),
        kind: "Person".to_owned(),
        username: account.username.clone(),
        name: account.display_name.clone(),
        summary: account.note.clone(),
        url: state.instance().url(&format!("/@{}", account.username)),
        avatar: account
            .avatar_ref
            .as_ref()
            .map(|reference| profile_picture_url(reference, ProfileSlot::Avatar, state.instance())),
        header: account
            .header_ref
            .as_ref()
            .map(|reference| profile_picture_url(reference, ProfileSlot::Header, state.instance())),
        followers: Some(format!("{actor}/followers")),
        following: Some(format!("{actor}/following")),
        outbox: Some(format!("{actor}/outbox")),
        inbox: Some(format!("{actor}/inbox")),
        shared_inbox: Some(state.instance().url("/inbox")),
        public_key_id: Some(format!("{actor}#main-key")),
        public_key_pem: account.public_key_pem.clone(),
        public_key_owner: None,
        published: Some(
            account
                .created_at
                .to_rfc3339_opts(SecondsFormat::Secs, true),
        ),
        discoverable: account.discoverable,
        indexable: account.indexable,
        manually_approves_followers: account.locked,
        extra,
    }
}

/// The `attachment` array a peer reads as the profile's extra rows.
///
/// Each row becomes a `PropertyValue`; `verified` is present only for a row whose stored
/// `verified_at` is set, so a peer can tell a confirmed link from one the reader typed.
/// `None` when the profile publishes no rows, because an empty array and an absent one
/// mean the same thing to a reader and only the absent one is omitted on the wire.
fn profile_attachment(fields: &Value) -> Option<Value> {
    let rows: Vec<Value> = fields
        .as_array()?
        .iter()
        .filter_map(|row| {
            let name = row.get("name")?.as_str()?;
            let value = row.get("value")?.as_str()?;
            let mut item = json!({"type": "PropertyValue", "name": name, "value": value});
            if row.get("verified_at").is_some_and(|at| !at.is_null()) {
                item["verified"] = json!(true);
            }
            Some(item)
        })
        .collect();
    if rows.is_empty() {
        return None;
    }
    Some(Value::Array(rows))
}

pub(crate) fn actor_url(state: &AppState, account: &AccountRow) -> String {
    account.uri.clone().unwrap_or_else(|| {
        state
            .instance()
            .url(&format!("/users/{}", account.username))
    })
}

/// The `Update` that tells a follower the actor document changed.
///
/// The object is the whole actor document, not a patch: peers replace what they cached, and
/// the fields a reader sees — name, summary, avatar and header — are all read from one
/// document. The activity is addressed to the public collection and copied to the followers
/// collection, the same shape Mastodon sends for a profile edit.
pub(crate) fn actor_update(state: &AppState, account: &AccountRow) -> Activity {
    let actor = actor_url(state, account);
    Activity::new(
        ActivityKind::Update,
        &actor,
        ActivityObject::Value(actor_document(state, account).to_json()),
    )
    .addressed_to(
        vec!["https://www.w3.org/ns/activitystreams#Public".to_owned()],
        vec![format!("{actor}/followers")],
    )
    .with_id(format!("{actor}#updates/{}", nodus_server_core::Id::new()))
}

pub(crate) fn status_url(state: &AppState, row: &StatusRow) -> String {
    row.uri
        .clone()
        .unwrap_or_else(|| state.instance().url(&format!("/statuses/{}", row.id)))
}

/// The handle every pre-4.2 Mastodon, and every peer that reads the actor document,
/// derives for the instance actor. The actor is served at `https://host/actor`.
pub(crate) const INSTANCE_ACTOR_USERNAME: &str = "instance.actor";

/// Whether a resolved local username names the instance actor rather than a stored
/// account. The bare domain is included because Mastodon 4.2+ uses `host@host` for its
/// own instance actor, and a peer may ask for that shape before reading ours.
fn is_instance_actor(username: &str, domain: &str) -> bool {
    username.eq_ignore_ascii_case(INSTANCE_ACTOR_USERNAME) || username.eq_ignore_ascii_case(domain)
}

/// The JRD for the instance actor, in the shape Mastodon's own instance actor answers
/// with: an `acct:` subject, the actor URL as the sole alias, a profile-page link and
/// an `activity+json` self link. Peers follow the self link, and some validate that the
/// subject's handle and the document's `preferredUsername` agree.
fn instance_webfinger(state: &AppState) -> Webfinger {
    let actor = state.instance().url("/actor");
    Webfinger {
        subject: format!("acct:{INSTANCE_ACTOR_USERNAME}@{}", state.instance().domain),
        aliases: vec![actor.clone()],
        links: vec![
            WebfingerLink::profile(&state.instance().url("/")),
            WebfingerLink::activitypub(&actor),
        ],
    }
}

fn local_username(resource: &str, domain: &str) -> Option<String> {
    if let Some(handle) = resource.strip_prefix("acct:") {
        let (username, host) = handle.rsplit_once('@')?;
        if !host.eq_ignore_ascii_case(domain) {
            return None;
        }
        return Some(username.to_owned());
    }
    let rest = resource
        .strip_prefix("https://")
        .or_else(|| resource.strip_prefix("http://"))?;
    let (_, path) = rest.split_once('/')?;
    if path.trim_end_matches('/') == "actor" {
        return Some(INSTANCE_ACTOR_USERNAME.to_owned());
    }
    path.strip_prefix("users/").map(str::to_owned)
}

fn document_response<D: Document>(document: &D) -> Response {
    let mut response = Json(document.document()).into_response();
    response.headers_mut().insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static(D::CONTENT_TYPE),
    );
    response
}

#[cfg(test)]
mod tests {

    fn strings(values: &[&str]) -> Vec<String> {
        values.iter().map(|value| (*value).to_owned()).collect()
    }

    #[test]
    fn public_and_unlisted_notes_copy_the_peers_addressing() {
        let public = "https://www.w3.org/ns/activitystreams#Public";
        let followers = "https://social.test/users/ada/followers";
        assert_eq!(
            super::addressed(&strings(&[public]), &strings(&[followers])),
            "public"
        );
        assert_eq!(
            super::addressed(&strings(&[followers]), &strings(&[public])),
            "unlisted"
        );
    }

    #[test]
    fn a_note_without_the_public_collection_stays_as_private_as_it_arrived() {
        let followers = "https://social.test/users/ada/followers";
        let eve = "https://mastodon.test/users/eve";
        assert_eq!(
            super::addressed(&strings(&[followers]), &strings(&[eve])),
            "private"
        );
        assert_eq!(super::addressed(&strings(&[eve]), &[]), "direct");
    }

    #[test]
    fn a_public_note_addresses_the_world_and_its_followers() {
        let actor = "https://social.test/users/ada";
        let (to, cc) = super::audience("public", actor, &[]);
        assert_eq!(to, vec!["https://www.w3.org/ns/activitystreams#Public"]);
        assert_eq!(cc, vec![format!("{actor}/followers")]);
    }

    #[test]
    fn a_direct_note_addresses_only_the_people_it_names() {
        let actor = "https://social.test/users/ada";
        let mentioned = vec!["https://mastodon.test/users/eve".to_owned()];
        let (to, cc) = super::audience("direct", actor, &mentioned);
        assert_eq!(to, mentioned);
        assert_eq!(cc, Vec::<String>::new());
    }

    #[test]
    fn a_private_note_reaches_followers_and_names_its_mentions() {
        let actor = "https://social.test/users/ada";
        let mentioned = vec!["https://mastodon.test/users/eve".to_owned()];
        let (to, cc) = super::audience("private", actor, &mentioned);
        assert_eq!(to, vec![format!("{actor}/followers")]);
        assert_eq!(cc, mentioned);
    }

    #[test]
    fn an_unlisted_note_keeps_the_public_collection_out_of_to() {
        let actor = "https://social.test/users/ada";
        let (to, cc) = super::audience("unlisted", actor, &[]);
        assert_eq!(to, vec![format!("{actor}/followers")]);
        assert_eq!(cc, vec!["https://www.w3.org/ns/activitystreams#Public"]);
    }

    #[test]
    fn note_language_reads_top_level_and_content_map_tags() {
        let tagged = Note::from_json(&serde_json::json!({
            "id": "https://remote.test/notes/lang-1",
            "type": "Note",
            "language": " ja-JP ",
            "content": "<p>こんにちは</p>"
        }))
        .expect("parse tagged note");
        assert_eq!(super::note_language(&tagged).as_deref(), Some("ja-JP"));

        let content_matched = Note::from_json(&serde_json::json!({
            "id": "https://remote.test/notes/lang-2",
            "type": "Note",
            "content": "<p>안녕하세요</p>",
            "contentMap": {
                "en": "<p>Hello</p>",
                "ko": "<p>안녕하세요</p>"
            }
        }))
        .expect("parse content-map note");
        assert_eq!(
            super::note_language(&content_matched).as_deref(),
            Some("ko"),
            "the contentMap entry matching the body wins over the first key"
        );

        let first_valid = Note::from_json(&serde_json::json!({
            "id": "https://remote.test/notes/lang-3",
            "type": "Note",
            "content": "<p>你好</p>",
            "contentMap": {
                "not a tag": "<p>other</p>",
                "zh-Hans": "<p>你好</p>"
            }
        }))
        .expect("parse content map with invalid key");
        assert_eq!(
            super::note_language(&first_valid).as_deref(),
            Some("zh-Hans")
        );

        let regional = Note::from_json(&serde_json::json!({
            "id": "https://remote.test/notes/lang-4",
            "type": "Note",
            "language": "en-US",
            "content": "<p>hello</p>"
        }))
        .expect("parse regional note");
        assert_eq!(super::note_language(&regional).as_deref(), Some("en-US"));

        let unmatched = Note::from_json(&serde_json::json!({
            "id": "https://remote.test/notes/lang-5",
            "type": "Note",
            "content": "<p>translated elsewhere</p>",
            "contentMap": {
                "en": "<p>hello</p>",
                "ko": "<p>안녕</p>"
            }
        }))
        .expect("parse content map without a body match");
        assert_eq!(
            super::note_language(&unmatched).as_deref(),
            Some("en"),
            "when no entry matches the body the first valid key is kept"
        );

        let invalid = Note::from_json(&serde_json::json!({
            "id": "https://remote.test/notes/lang-6",
            "type": "Note",
            "language": "english",
            "content": "<p>no tag</p>",
            "contentMap": { "ka": "<p>no tag</p>" }
        }))
        .expect("parse note with invalid top-level language");
        assert_eq!(
            super::note_language(&invalid).as_deref(),
            Some("ka"),
            "an unusable top-level tag falls through to contentMap"
        );

        let unusable = Note::from_json(&serde_json::json!({
            "id": "https://remote.test/notes/lang-7",
            "type": "Note",
            "language": "english",
            "content": "<p>no tag</p>",
            "contentMap": { "en_US": "<p>no tag</p>" }
        }))
        .expect("parse note with invalid language");
        assert_eq!(super::note_language(&unusable), None);
    }
    use super::*;
    use nodus_server_core::Id;
    use nodus_server_store::Store;

    fn attachment_metadata(document: &Value) -> Vec<(String, String)> {
        let note = Note::from_json(document).expect("parse note");
        super::remote_attachments(&note, document)
            .into_iter()
            .map(|attachment| (attachment.url.to_owned(), attachment.content_type))
            .collect()
    }

    #[test]
    fn a_misskey_document_keeps_its_declared_image_media_type() {
        let document = serde_json::json!({
            "id": "https://misskey.test/notes/1",
            "type": "Note",
            "attachment": [{
                "type": "Document",
                "mediaType": "image/webp",
                "url": "https://misskey.test/files/abc.webp",
                "name": "a webp"
            }]
        });
        assert_eq!(
            attachment_metadata(&document),
            vec![(
                "https://misskey.test/files/abc.webp".to_owned(),
                "image/webp".to_owned()
            )]
        );
        assert_eq!(
            crate::dto::MediaAttachmentDto::kind_name("image/webp"),
            "image",
            "the DTO must render a declared webp as an image"
        );
    }

    #[test]
    fn a_pdf_document_stays_an_unknown_file() {
        let document = serde_json::json!({
            "id": "https://misskey.test/notes/2",
            "type": "Note",
            "attachment": [
                {
                    "type": "Document",
                    "mediaType": "application/pdf",
                    "url": "https://misskey.test/files/paper.pdf"
                },
                {
                    "type": "Document",
                    "url": "https://misskey.test/files/blob.bin"
                }
            ]
        });
        assert_eq!(
            attachment_metadata(&document),
            vec![
                (
                    "https://misskey.test/files/paper.pdf".to_owned(),
                    "application/pdf".to_owned()
                ),
                (
                    "https://misskey.test/files/blob.bin".to_owned(),
                    "application/octet-stream".to_owned()
                )
            ]
        );
        assert_eq!(
            crate::dto::MediaAttachmentDto::kind_name("application/pdf"),
            "unknown"
        );
        assert_eq!(
            crate::dto::MediaAttachmentDto::kind_name("application/octet-stream"),
            "unknown"
        );
    }

    #[test]
    fn an_image_prefers_a_valid_declared_media_type() {
        let document = serde_json::json!({
            "id": "https://mastodon.test/notes/3",
            "type": "Note",
            "attachment": [
                {
                    "type": "Image",
                    "mediaType": "IMAGE/PNG; charset=binary",
                    "url": "https://mastodon.test/media/3.png"
                },
                {
                    "type": "Image",
                    "url": "https://mastodon.test/media/4.jpg"
                }
            ]
        });
        assert_eq!(
            attachment_metadata(&document),
            vec![
                (
                    "https://mastodon.test/media/3.png".to_owned(),
                    "image/png".to_owned()
                ),
                (
                    "https://mastodon.test/media/4.jpg".to_owned(),
                    "image/jpeg".to_owned()
                )
            ]
        );
    }

    #[test]
    fn an_invalid_media_type_falls_back_to_the_attachment_kind() {
        let document = serde_json::json!({
            "id": "https://misskey.test/notes/4",
            "type": "Note",
            "attachment": [
                {
                    "type": "Image",
                    "mediaType": "text/html",
                    "url": "https://misskey.test/files/a"
                },
                {
                    "type": "Video",
                    "mediaType": "not a mime type",
                    "url": "https://misskey.test/files/b"
                },
                {
                    "type": "Document",
                    "mediaType": "<script>alert(1)</script>",
                    "url": "https://misskey.test/files/c"
                },
                {
                    "type": "Document",
                    "mediaType": "image/svg+xml",
                    "url": "https://misskey.test/files/d"
                }
            ]
        });
        assert_eq!(
            attachment_metadata(&document),
            vec![
                (
                    "https://misskey.test/files/a".to_owned(),
                    "image/jpeg".to_owned()
                ),
                (
                    "https://misskey.test/files/b".to_owned(),
                    "video/mp4".to_owned()
                ),
                (
                    "https://misskey.test/files/c".to_owned(),
                    "application/octet-stream".to_owned()
                ),
                (
                    "https://misskey.test/files/d".to_owned(),
                    "application/octet-stream".to_owned()
                )
            ]
        );
    }

    #[test]
    fn an_unknown_attachment_kind_needs_a_usable_media_type() {
        let document = serde_json::json!({
            "id": "https://misskey.test/notes/5",
            "type": "Note",
            "attachment": [
                {
                    "type": "Page",
                    "mediaType": "image/webp",
                    "url": "https://misskey.test/files/page.webp"
                },
                {
                    "type": "Page",
                    "mediaType": "text/html",
                    "url": "https://misskey.test/files/page.html"
                },
                {
                    "type": "Image",
                    "url": "http://127.0.0.1/private.png"
                }
            ]
        });
        assert_eq!(
            attachment_metadata(&document),
            vec![(
                "https://misskey.test/files/page.webp".to_owned(),
                "image/webp".to_owned()
            )]
        );
    }

    async fn with_isolated_state<F, Fut>(body: F)
    where
        F: FnOnce(Store, AppState) -> Fut,
        Fut: std::future::Future<Output = ()>,
    {
        let Ok(url) = std::env::var("DATABASE_URL") else {
            return;
        };
        let admin = Store::connect(&url, 1).await.expect("connect to postgres");
        let schema = format!("pgtest_{}", Id::new());
        sqlx::query(&format!("CREATE SCHEMA \"{schema}\""))
            .execute(admin.pool())
            .await
            .expect("create isolated test schema");

        let sep = if url.contains('?') { '&' } else { '?' };
        let schema_url = format!("{url}{sep}options=-csearch_path%3D{schema}%2Cpublic");
        let store = Store::connect(&schema_url, 5)
            .await
            .expect("connect isolated store");
        store.migrate().await.expect("run migrations");

        let state = AppState::new(
            store.clone(),
            crate::InstanceConfig {
                domain: "social.test".to_owned(),
                base_url: "https://social.test".to_owned(),
                title: "Nodus test".to_owned(),
                description: "A test instance".to_owned(),
                contact_email: None,
                api_version: "4.3.0".to_owned(),
                version: "0.1.0".to_owned(),
                registrations_open: false,
            },
        );
        body(store, state).await;

        let _ = sqlx::query(&format!("DROP SCHEMA IF EXISTS \"{schema}\" CASCADE"))
            .execute(admin.pool())
            .await;
    }

    #[tokio::test]
    async fn ingest_note_sanitizes_html_and_escapes_summary() {
        with_isolated_state(|store, state| async move {
            let remote = accounts::upsert_remote(
                store.pool(),
                &accounts::RemoteAccount {
                    uri: "https://remote.test/users/mallory",
                    username: "mallory",
                    domain: "remote.test",
                    display_name: "Mallory",
                    note: "",
                    avatar_url: None,
                    header_url: None,
                    inbox_url: Some("https://remote.test/users/mallory/inbox"),
                    shared_inbox_url: None,
                    public_key_pem: None,
                    locked: false,
                    bot: false,
                },
            )
            .await
            .expect("upsert remote account");

            let note_uri = format!("https://remote.test/notes/{}", Id::new());
            let note_json = serde_json::json!({
                "id": note_uri,
                "type": "Note",
                "published": "2026-01-01T00:00:00Z",
                "summary": "<script>alert('cw')</script> & warning",
                "sensitive": true,
                "content": "<p>Hello <span class=\"h-card\"><a class=\"u-url mention\" href=\"https://social.test/@alice\">@alice</a></span></p><script>alert(1)</script><img src=x onerror=alert(2)><a href=\"javascript:alert(3)\">evil</a>"
            });

            ingest_note(&state, &remote, &note_json)
                .await
                .expect("ingest note");

            let stored = statuses::by_uri(store.pool(), &note_uri)
                .await
                .expect("lookup")
                .expect("stored status");

            assert!(!stored.content_html.contains("<script"));
            assert!(!stored.content_html.contains("alert(1)"));
            assert!(!stored.content_html.contains("<img"));
            assert!(!stored.content_html.contains("onerror"));
            assert!(!stored.content_html.contains("javascript:"));
            assert!(
                stored.content_html.contains(
                    r#"<span class="h-card"><a class="u-url mention" href="https://social.test/@alice" target="_blank" rel="nofollow noopener noreferrer">@alice</a></span>"#
                ),
                "mention formatting lost: {}",
                stored.content_html
            );
            assert!(stored.content_html.contains(">evil</a>"), "unwrapped link text lost");
            assert!(!stored.content.contains("alert(1)"));
            assert!(!stored.spoiler_text.contains('<'));
            assert!(stored.spoiler_text.contains("&lt;script&gt;"));
            assert!(stored.spoiler_text.contains("&amp;"));
        })
        .await;
    }

    #[tokio::test]
    async fn a_misskey_quote_strips_quote_inline_and_links_its_target() {
        with_isolated_state(|store, state| async move {
            let remote = accounts::upsert_remote(
                store.pool(),
                &accounts::RemoteAccount {
                    uri: "https://misskey.io/users/alice",
                    username: "alice",
                    domain: "misskey.io",
                    display_name: "Alice",
                    note: "",
                    avatar_url: None,
                    header_url: None,
                    inbox_url: Some("https://misskey.io/users/alice/inbox"),
                    shared_inbox_url: None,
                    public_key_pem: None,
                    locked: false,
                    bot: false,
                },
            )
            .await
            .expect("upsert remote account");

            let target_uri = "https://misskey.io/notes/auc9cgdy8zgo25ts";
            let target = serde_json::json!({
                "id": target_uri,
                "type": "Note",
                "attributedTo": remote.uri,
                "published": "2026-01-01T00:00:00Z",
                "content": "<p>quoted body</p>"
            });
            ingest_note(&state, &remote, &target)
                .await
                .expect("ingest target");
            let target_row = statuses::by_uri(store.pool(), target_uri)
                .await
                .expect("lookup target")
                .expect("target stored");
            assert_eq!(
                target_row.id,
                Id::deterministic(target_uri, 1_767_225_600_000).to_string(),
                "a quoted target derives its id from its canonical uri and published time"
            );

            let source_uri = "https://misskey.io/notes/av3fvlm6misl3fzj";
            let source = serde_json::json!({
                "id": source_uri,
                "type": "Note",
                "attributedTo": remote.uri,
                "published": "2026-01-02T00:00:00Z",
                "quoteUrl": target_uri,
                "_misskey_quote": target_uri,
                "content": format!(
                    r#"<p>quote body <a class="mention hashtag" href="https://misskey.io/tags/rust">#rust</a></p><span class="quote-inline">RE: <a href="{target_uri}">{target_uri}</a></span>"#
                )
            });
            ingest_note(&state, &remote, &source)
                .await
                .expect("ingest quote");

            let row = statuses::by_uri(store.pool(), source_uri)
                .await
                .expect("lookup quote")
                .expect("quote stored");
            assert!(
                row.content_html.contains("quote body") && row.content_html.contains("#rust"),
                "body lost: {}",
                row.content_html
            );
            assert!(!row.content_html.contains("quote-inline"), "{}", row.content_html);
            assert!(!row.content_html.contains("RE:"), "{}", row.content_html);
            assert!(!row.content_html.contains(target_uri), "{}", row.content_html);
            assert!(row.content.contains("quote body"));
            assert!(!row.content.contains("RE:"));
            assert!(!row.content.contains(target_uri));
            assert_eq!(
                nodus_server_store::quotes::target_id(store.pool(), &row.id)
                    .await
                    .expect("read quote relation"),
                Some(target_row.id),
                "the quoted status is linked to the stored target"
            );
        })
        .await;
    }

    #[tokio::test]
    async fn a_missing_quote_target_keeps_the_relation_and_strips_the_body() {
        with_isolated_state(|store, state| async move {
            let remote = accounts::upsert_remote(
                store.pool(),
                &accounts::RemoteAccount {
                    uri: "https://misskey.io/users/alice",
                    username: "alice",
                    domain: "misskey.io",
                    display_name: "Alice",
                    note: "",
                    avatar_url: None,
                    header_url: None,
                    inbox_url: Some("https://misskey.io/users/alice/inbox"),
                    shared_inbox_url: None,
                    public_key_pem: None,
                    locked: false,
                    bot: false,
                },
            )
            .await
            .expect("upsert remote account");

            let target_uri = "https://misskey.io/notes/missing";
            let source_uri = "https://misskey.io/notes/source";
            let source = serde_json::json!({
                "id": source_uri,
                "type": "Note",
                "attributedTo": remote.uri,
                "published": "2026-01-02T00:00:00Z",
                "quoteUrl": target_uri,
                "content": format!(
                    r#"<p>still here</p><span class="quote-inline">RE: <a href="{target_uri}">{target_uri}</a></span>"#
                )
            });
            super::ingest_quoted_note(&state, &remote, &source)
                .await
                .expect("ingest quote without following");

            let row = statuses::by_uri(store.pool(), source_uri)
                .await
                .expect("lookup quote")
                .expect("quote stored");
            assert!(row.content_html.contains("still here"));
            assert!(!row.content_html.contains("quote-inline"));
            assert!(!row.content.contains("RE:"));
            let link = nodus_server_store::quotes::link(store.pool(), &row.id)
                .await
                .expect("read quote relation")
                .expect("relation kept");
            assert_eq!(link.quoted_uri, target_uri);
            assert_eq!(link.target_id, None);
        })
        .await;
    }

    #[tokio::test]
    async fn upsert_remote_actor_sanitizes_summary_and_escapes_name() {
        with_isolated_state(|_store, state| async move {
            let actor_url = format!("https://remote.test/users/{}", Id::new());
            let actor = Actor {
                id: actor_url.clone(),
                kind: "Person".to_owned(),
                username: "mallory".to_owned(),
                name: "<script>alert('name')</script> & <b>Mallory</b>".to_owned(),
                summary: "<p>Bio <a href=\"https://remote.test/@mallory\">profile</a></p><script>alert(1)</script><img src=x onerror=alert(2)>".to_owned(),
                url: actor_url.clone(),
                avatar: None,
                header: None,
                followers: None,
                following: None,
                outbox: None,
                inbox: Some(format!("{actor_url}/inbox")),
                shared_inbox: None,
                public_key_pem: None,
                public_key_id: None,
                public_key_owner: None,
                published: None,
                discoverable: true,
                indexable: true,
                manually_approves_followers: false,
                extra: Map::default(),
            };

            let row = upsert_remote_actor(&state, &actor_url, "remote.test", &actor)
                .await
                .expect("upsert remote actor");

            assert!(!row.display_name.contains('<'));
            assert!(row.display_name.contains("&lt;script&gt;"));
            assert!(row.display_name.contains("&amp;"));
            assert!(!row.note.contains("<script"));
            assert!(!row.note.contains("alert(1)"));
            assert!(!row.note.contains("<img"));
            assert!(!row.note.contains("onerror"));
            assert!(
                row.note.contains(
                    r#"<p>Bio <a href="https://remote.test/@mallory" target="_blank" rel="nofollow noopener noreferrer">profile</a></p>"#
                ),
                "bio was: {}",
                row.note
            );
            assert_eq!(row.inbox_url, Some(format!("{actor_url}/inbox")));
        })
        .await;
    }

    #[tokio::test]
    async fn upsert_remote_actor_drops_non_public_inboxes() {
        with_isolated_state(|_store, state| async move {
            let cases = [
                (
                    "https://127.0.0.1/users/mallory/inbox",
                    "https://169.254.169.254/inbox",
                ),
                (
                    "https://10.0.0.1/users/mallory/inbox",
                    "https://192.168.1.5/inbox",
                ),
                (
                    "http://remote.test/users/mallory/inbox",
                    "https://[fe80::1]/inbox",
                ),
            ];
            for (index, (inbox, shared_inbox)) in cases.into_iter().enumerate() {
                let actor_url = format!("https://remote.test/users/{}", Id::new());
                let username = format!("mallory{index}");
                let actor = Actor {
                    id: actor_url.clone(),
                    kind: "Person".to_owned(),
                    username,
                    name: "Mallory".to_owned(),
                    summary: String::new(),
                    url: actor_url.clone(),
                    avatar: None,
                    header: None,
                    followers: None,
                    following: None,
                    outbox: None,
                    inbox: Some(inbox.to_owned()),
                    shared_inbox: Some(shared_inbox.to_owned()),
                    public_key_pem: None,
                    public_key_id: None,
                    public_key_owner: None,
                    published: None,
                    discoverable: true,
                    indexable: true,
                    manually_approves_followers: false,
                    extra: Map::default(),
                };

                let row = upsert_remote_actor(&state, &actor_url, "remote.test", &actor)
                    .await
                    .expect("upsert remote actor");
                assert_eq!(row.inbox_url, None, "inbox {inbox} must be dropped");
                assert_eq!(
                    row.shared_inbox_url, None,
                    "shared inbox {shared_inbox} must be dropped"
                );
            }
        })
        .await;
    }

    #[test]
    fn webfinger_accepts_the_local_acct_form() {
        assert_eq!(
            local_username("acct:alice@social.test", "social.test"),
            Some("alice".to_owned())
        );
        assert_eq!(local_username("acct:alice@other.test", "social.test"), None);
    }

    #[test]
    fn webfinger_accepts_the_actor_url_form() {
        assert_eq!(
            local_username("https://social.test/users/alice", "social.test"),
            Some("alice".to_owned())
        );
        assert_eq!(
            local_username("https://social.test/actor", "social.test"),
            Some(INSTANCE_ACTOR_USERNAME.to_owned())
        );
    }

    #[test]
    fn the_instance_actor_answers_to_the_legacy_and_domain_handles() {
        assert!(is_instance_actor("instance.actor", "social.test"));
        assert!(is_instance_actor("SOCIAL.TEST", "social.test"));
        assert!(!is_instance_actor("alice", "social.test"));
    }

    async fn seed_remote(store: &Store, uri: &str) -> AccountRow {
        let domain = uri
            .split("://")
            .nth(1)
            .and_then(|rest| rest.split('/').next())
            .unwrap_or("remote.test");
        let username = uri.rsplit('/').next().unwrap_or("remote");
        let inbox = format!("{uri}/inbox");
        accounts::upsert_remote(
            store.pool(),
            &accounts::RemoteAccount {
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

    fn move_activity_naming(actor: &str, object: &str, target: &str) -> Activity {
        let mut extra = Map::new();
        extra.insert("target".to_owned(), serde_json::json!(target));
        Activity {
            id: Some(format!("{actor}#moves/{}", Id::new())),
            kind: ActivityKind::Move,
            actor: actor.to_owned(),
            object: ActivityObject::Id(object.to_owned()),
            to: Vec::new(),
            cc: Vec::new(),
            extra,
        }
    }

    fn move_activity(actor: &str, target: &str) -> Activity {
        move_activity_naming(actor, actor, target)
    }

    #[tokio::test]
    async fn an_unverified_move_changes_nothing() {
        with_isolated_state(|store, state| async move {
            let mover_uri = "https://old.test/users/a";
            let target_uri = "https://missing.invalid/users/a";
            seed_remote(&store, mover_uri).await;
            seed_remote(&store, target_uri).await;
            let stranger = "https://stranger.test/users/b".to_owned();
            accounts::set_also_known_as(store.pool(), target_uri, &[stranger.clone()])
                .await
                .expect("seed target aliases");

            ingest_activity(&state, &move_activity(mover_uri, target_uri))
                .await
                .expect("ingest move");

            let stored = accounts::by_uri(store.pool(), mover_uri)
                .await
                .expect("read mover")
                .expect("mover row");
            assert!(stored.moved_to.is_none());
            let target = accounts::by_uri(store.pool(), target_uri)
                .await
                .expect("read target")
                .expect("target row");
            assert_eq!(target.also_known_as, vec![stranger]);
        })
        .await;
    }

    #[tokio::test]
    async fn a_move_the_target_acknowledges_is_recorded_without_deleting_anything() {
        with_isolated_state(|store, state| async move {
            let mover_uri = "https://old.test/users/a";
            let mover = seed_remote(&store, mover_uri).await;
            let heir = accounts::insert(
                store.pool(),
                &accounts::NewAccount {
                    username: "heir",
                    display_name: "Heir",
                    note: "",
                    bot: false,
                    locked: false,
                },
            )
            .await
            .expect("insert local heir");
            accounts::add_alias(store.pool(), &heir.id, mover_uri)
                .await
                .expect("seed target aliases");
            let target_uri = format!("https://social.test/users/{}", heir.username);
            let status_uri = format!("https://old.test/notes/{}", Id::new());
            statuses::upsert_remote(
                store.pool(),
                &statuses::NewRemoteStatus {
                    id: &Id::new().to_string(),
                    account_id: &mover.id,
                    uri: &status_uri,
                    content: "before the move",
                    content_html: "<p>before the move</p>",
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
            .expect("seed status");

            ingest_activity(&state, &move_activity(mover_uri, &target_uri))
                .await
                .expect("ingest move");

            let stored = accounts::by_uri(store.pool(), mover_uri)
                .await
                .expect("read mover")
                .expect("mover row");
            assert_eq!(stored.moved_to.as_deref(), Some(target_uri.as_str()));
            assert!(statuses::by_uri(store.pool(), &status_uri)
                .await
                .expect("read status")
                .is_some());
        })
        .await;
    }

    #[tokio::test]
    async fn a_move_to_an_uncached_actor_is_ignored() {
        with_isolated_state(|store, state| async move {
            let mover_uri = "https://old.test/users/a";
            seed_remote(&store, mover_uri).await;
            ingest_activity(
                &state,
                &move_activity(mover_uri, "https://missing.invalid/users/a"),
            )
            .await
            .expect("an unverifiable move is ignored");

            let stored = accounts::by_uri(store.pool(), mover_uri)
                .await
                .expect("read mover")
                .expect("mover row");
            assert!(stored.moved_to.is_none());
        })
        .await;
    }

    #[tokio::test]
    async fn a_move_from_an_uncached_actor_is_rejected() {
        with_isolated_state(|_store, state| async move {
            let error = ingest_activity(
                &state,
                &move_activity(
                    "https://missing.invalid/users/a",
                    "https://new.test/users/a",
                ),
            )
            .await
            .expect_err("an actor we cannot fetch cannot move");
            assert!(!error.message().is_empty());
        })
        .await;
    }

    #[tokio::test]
    async fn a_stale_remote_target_cache_does_not_confirm_a_move() {
        with_isolated_state(|store, state| async move {
            let mover_uri = "https://old.test/users/a";
            let target_uri = "https://missing.invalid/users/a";
            seed_remote(&store, mover_uri).await;
            seed_remote(&store, target_uri).await;
            // The cache still names the mover, but the target cannot be re-read: a stale
            // alias must not stand in for the target's current document.
            accounts::set_also_known_as(store.pool(), target_uri, &[mover_uri.to_owned()])
                .await
                .expect("seed stale consent");

            ingest_activity(&state, &move_activity(mover_uri, target_uri))
                .await
                .expect("a move that cannot be verified is ignored");

            let stored = accounts::by_uri(store.pool(), mover_uri)
                .await
                .expect("read mover")
                .expect("mover row");
            assert!(stored.moved_to.is_none());
            let target = accounts::by_uri(store.pool(), target_uri)
                .await
                .expect("read target")
                .expect("target row");
            assert_eq!(target.also_known_as, vec![mover_uri.to_owned()]);
        })
        .await;
    }

    #[tokio::test]
    async fn a_fresh_remote_target_document_replaces_the_stale_alias_cache() {
        with_isolated_state(|store, state| async move {
            let mover_uri = "https://old.test/users/a";
            let target_uri = "https://new.test/users/a";
            let mover = seed_remote(&store, mover_uri).await;
            seed_remote(&store, target_uri).await;
            accounts::set_also_known_as(store.pool(), target_uri, &[mover_uri.to_owned()])
                .await
                .expect("seed stale consent");
            let activity = move_activity(mover_uri, target_uri);

            // A removed alias in the fresh document wins over a cached alias naming the
            // mover: an unconsented move must be ignored and the cache updated.
            let stranger = "https://stranger.test/users/b";
            let removed = serde_json::json!({
                "@context": "https://www.w3.org/ns/activitystreams",
                "id": target_uri,
                "type": "Person",
                "preferredUsername": "a",
                "alsoKnownAs": [stranger],
            });
            let actor = Actor::from_json(&removed).expect("parse removed alias document");
            super::apply_remote_move(&state, &mover, &activity, target_uri, "new.test", &actor)
                .await
                .expect("apply removed alias document");
            let stored = accounts::by_uri(store.pool(), mover_uri)
                .await
                .expect("read mover")
                .expect("mover row");
            assert!(stored.moved_to.is_none());
            let target = accounts::by_uri(store.pool(), target_uri)
                .await
                .expect("read target")
                .expect("target row");
            assert_eq!(target.also_known_as, vec![stranger.to_owned()]);

            // A newly added alias in the fresh document wins over a cache that omits it.
            let named = serde_json::json!({
                "@context": "https://www.w3.org/ns/activitystreams",
                "id": target_uri,
                "type": "Person",
                "preferredUsername": "a",
                "alsoKnownAs": [mover_uri],
            });
            let actor = Actor::from_json(&named).expect("parse named alias document");
            super::apply_remote_move(&state, &mover, &activity, target_uri, "new.test", &actor)
                .await
                .expect("apply named alias document");
            let stored = accounts::by_uri(store.pool(), mover_uri)
                .await
                .expect("read mover")
                .expect("mover row");
            assert_eq!(stored.moved_to.as_deref(), Some(target_uri));
            let target = accounts::by_uri(store.pool(), target_uri)
                .await
                .expect("read target")
                .expect("target row");
            assert_eq!(target.also_known_as, vec![mover_uri.to_owned()]);
        })
        .await;
    }

    #[tokio::test]
    async fn a_move_to_a_local_account_without_a_minted_uri_is_recorded() {
        with_isolated_state(|store, state| async move {
            let mover_uri = "https://old.test/users/a";
            seed_remote(&store, mover_uri).await;
            let heir = accounts::insert(
                store.pool(),
                &accounts::NewAccount {
                    username: "unminted_heir",
                    display_name: "Unminted Heir",
                    note: "",
                    bot: false,
                    locked: false,
                },
            )
            .await
            .expect("insert local heir");
            assert!(heir.uri.is_none(), "the local account has no minted uri");
            accounts::add_alias(store.pool(), &heir.id, mover_uri)
                .await
                .expect("seed target aliases");
            let target_uri = format!("https://social.test/users/{}", heir.username);

            ingest_activity(&state, &move_activity(mover_uri, &target_uri))
                .await
                .expect("ingest move to a local target");

            let stored = accounts::by_uri(store.pool(), mover_uri)
                .await
                .expect("read mover")
                .expect("mover row");
            assert_eq!(stored.moved_to.as_deref(), Some(target_uri.as_str()));
        })
        .await;
    }

    #[tokio::test]
    async fn a_move_whose_object_is_not_its_actor_is_ignored() {
        with_isolated_state(|store, state| async move {
            let mover_uri = "https://old.test/users/a";
            seed_remote(&store, mover_uri).await;
            let heir = accounts::insert(
                store.pool(),
                &accounts::NewAccount {
                    username: "object_heir",
                    display_name: "Object Heir",
                    note: "",
                    bot: false,
                    locked: false,
                },
            )
            .await
            .expect("insert local heir");
            accounts::add_alias(store.pool(), &heir.id, mover_uri)
                .await
                .expect("seed target aliases");
            let target_uri = format!("https://social.test/users/{}", heir.username);

            ingest_activity(
                &state,
                &move_activity_naming(mover_uri, "https://other.test/users/b", &target_uri),
            )
            .await
            .expect("a move for another object is ignored");

            let stored = accounts::by_uri(store.pool(), mover_uri)
                .await
                .expect("read mover")
                .expect("mover row");
            assert!(stored.moved_to.is_none());
        })
        .await;
    }

    #[test]
    fn a_flag_with_an_array_object_is_parsed_with_its_targets() {
        let value = serde_json::json!({
            "id": "https://remote.test/reports/1",
            "type": "Flag",
            "actor": "https://remote.test/users/mallory",
            "content": "spam",
            "object": [
                "https://remote.test/users/spammer",
                {"id": "https://remote.test/notes/9"}
            ]
        });
        let activity = super::flag_activity(&value).expect("flag parsed");
        assert_eq!(activity.kind, ActivityKind::Flag);
        assert_eq!(activity.actor, "https://remote.test/users/mallory");
        assert_eq!(
            super::flag_targets(&activity),
            vec![
                "https://remote.test/users/spammer".to_owned(),
                "https://remote.test/notes/9".to_owned()
            ]
        );
    }

    #[test]
    fn the_flag_fallback_only_handles_array_objects() {
        assert!(super::flag_activity(&serde_json::json!({
            "type": "Flag",
            "actor": "https://remote.test/users/mallory",
            "object": "https://remote.test/users/spammer"
        }))
        .is_none());
        assert!(super::flag_activity(&serde_json::json!({
            "type": "Create",
            "actor": "https://remote.test/users/mallory",
            "object": []
        }))
        .is_none());
    }

    #[test]
    fn hashtags_are_lowercased_deduplicated_and_ignore_mentions() {
        let note = Note::from_json(&serde_json::json!({
            "id": "https://remote.test/notes/1",
            "type": "Note",
            "content": "<p>hi</p>",
            "tag": [
                {"type": "Hashtag", "name": "#Rust"},
                {"type": "Hashtag", "name": "#rust"},
                {"type": "Mention", "href": "https://remote.test/users/eve"},
                {"type": "Hashtag", "name": "#"}
            ]
        }))
        .expect("note parses");
        assert_eq!(super::hashtags_of(&note), vec!["rust".to_owned()]);
    }

    #[tokio::test]
    async fn an_ingested_note_keeps_mentions_tags_and_media() {
        with_isolated_state(|store, state| async move {
            let author = seed_remote(&store, "https://remote.test/users/mallory").await;
            let mentioned = seed_remote(&store, "https://remote.test/users/eve").await;
            let note_uri = format!("https://remote.test/notes/{}", Id::new());
            let note = serde_json::json!({
                "id": note_uri,
                "type": "Note",
                "published": "2026-01-01T00:00:00Z",
                "content": "<p>look</p>",
                "tag": [
                    {"type": "Mention", "href": mentioned.uri.clone().unwrap()},
                    {"type": "Hashtag", "name": "#Rust"}
                ],
                "attachment": [{
                    "type": "Image",
                    "url": "https://remote.test/media/1.png",
                    "name": "alt text",
                    "width": 640,
                    "height": 480
                }]
            });

            ingest_note(&state, &author, &note)
                .await
                .expect("ingest note");

            let row = statuses::by_uri(store.pool(), &note_uri)
                .await
                .expect("lookup")
                .expect("stored status");
            assert_eq!(
                statuses::mentions_of(store.pool(), &row.id)
                    .await
                    .expect("read mentions"),
                vec![mentioned.id.clone()]
            );
            assert_eq!(
                statuses::tags_of(store.pool(), &row.id)
                    .await
                    .expect("read tags"),
                vec!["rust".to_owned()]
            );
            let stored = media::by_status(store.pool(), &row.id)
                .await
                .expect("read media");
            assert_eq!(stored.len(), 1);
            assert_eq!(
                stored[0].remote_url.as_deref(),
                Some("https://remote.test/media/1.png")
            );
            assert_eq!(stored[0].description, "alt text");
        })
        .await;
    }

    #[tokio::test]
    async fn an_ingested_note_serves_tags_emoji_and_media_in_its_dto() {
        with_isolated_state(|store, state| async move {
            let author = seed_remote(&store, "https://remote.test/users/mallory").await;
            let mentioned = seed_remote(&store, "https://remote.test/users/eve").await;
            let note_uri = format!("https://remote.test/notes/{}", Id::new());
            let note = serde_json::json!({
                "id": note_uri,
                "type": "Note",
                "published": "2026-01-01T00:00:00Z",
                "content": "<p>:ferris: look #Rust</p>",
                "tag": [
                    {"type": "Mention", "href": mentioned.uri.clone().unwrap()},
                    {"type": "Hashtag", "name": "#Rust"},
                    {"type": "Hashtag", "name": "#fedi"},
                    {"type": "Emoji", "name": ":ferris:", "icon": {"type": "Image", "url": "https://remote.test/emoji/ferris.png"}}
                ],
                "attachment": [{
                    "type": "Image",
                    "url": "https://remote.test/media/1.png",
                    "name": "alt text",
                    "width": 640,
                    "height": 480
                }]
            });

            ingest_note(&state, &author, &note)
                .await
                .expect("ingest note");
            let row = statuses::by_uri(store.pool(), &note_uri)
                .await
                .expect("lookup")
                .expect("stored status");
            let dto = crate::statuses::dto(&state, &row, None)
                .await
                .expect("build status dto");
            let body = serde_json::to_value(dto).expect("serialize status dto");

            assert_eq!(body["tags"][0]["name"], "fedi");
            assert_eq!(body["tags"][1]["name"], "rust");
            assert_eq!(body["mentions"][0]["username"], "eve");
            assert_eq!(
                body["mentions"][0]["url"], "https://remote.test/@eve",
                "a remote mention links to the profile the peer holds"
            );
            assert_eq!(body["emojis"][0]["shortcode"], "ferris");
            assert_eq!(
                body["emojis"][0]["url"],
                "https://remote.test/emoji/ferris.png"
            );
            assert_eq!(
                body["media_attachments"][0]["url"],
                "https://remote.test/media/1.png"
            );
            assert_eq!(body["media_attachments"][0]["type"], "image");
        })
        .await;
    }

    #[tokio::test]
    async fn a_misskey_note_emoji_is_stored_and_served_in_the_status_dto() {
        with_isolated_state(|store, state| async move {
            let author = seed_remote(&store, "https://misskey.test/users/mallory").await;
            let note_uri = format!("https://misskey.test/notes/{}", Id::new());
            let note = serde_json::json!({
                "id": note_uri,
                "type": "Note",
                "content": "<p>:role_nsfw: spoilered</p>",
                "tag": [
                    {"type": "Emoji", "name": ":role_nsfw:", "icon": {"url": "https://misskey.test/emoji/role_nsfw.png"}},
                    {"type": "Emoji", "name": "bad_one", "icon": {"url": "javascript:alert(1)"}}
                ]
            });

            ingest_note(&state, &author, &note)
                .await
                .expect("ingest misskey note");
            let row = statuses::by_uri(store.pool(), &note_uri)
                .await
                .expect("lookup")
                .expect("stored status");
            assert!(
                row.content.contains(":role_nsfw:"),
                "the body keeps its shortcode for the client to replace, got: {}",
                row.content
            );
            assert_eq!(
                statuses::emojis_of(store.pool(), &row.id)
                    .await
                    .expect("read emojis"),
                vec![statuses::StatusEmoji {
                    shortcode: "role_nsfw".to_owned(),
                    url: "https://misskey.test/emoji/role_nsfw.png".to_owned(),
                }]
            );
            let dto = crate::statuses::dto(&state, &row, None)
                .await
                .expect("build status dto");
            let body = serde_json::to_value(dto).expect("serialize status dto");
            assert_eq!(body["emojis"][0]["shortcode"], "role_nsfw");
            assert_eq!(
                body["emojis"][0]["url"],
                "https://misskey.test/emoji/role_nsfw.png"
            );
            assert_eq!(
                body["emojis"][0]["static_url"],
                "https://misskey.test/emoji/role_nsfw.png"
            );
            assert_eq!(body["emojis"][0]["visible_in_picker"], true);
        })
        .await;
    }

    #[tokio::test]
    async fn an_actor_tag_emoji_is_stored_when_the_actor_is_upserted() {
        with_isolated_state(|_store, state| async move {
            let actor_url = format!("https://remote.test/users/emoji-{}", Id::new());
            let document = serde_json::json!({
                "id": actor_url,
                "type": "Person",
                "preferredUsername": "emoji_fan",
                "name": "Emoji :nsfw: Fan",
                "summary": "<p>my emoji :nsfw:</p>",
                "tag": [
                    {"type": "Emoji", "name": ":nsfw:", "icon": {"type": "Image", "url": "https://remote.test/emoji/nsfw.png"}}
                ]
            });
            let actor = Actor::from_json(&document).expect("parse actor document");
            let row = upsert_remote_actor(&state, &actor_url, "remote.test", &actor)
                .await
                .expect("upsert remote actor");
            assert_eq!(
                row.emojis,
                serde_json::json!([{
                    "shortcode": "nsfw",
                    "url": "https://remote.test/emoji/nsfw.png"
                }])
            );
            let dto = crate::dto::AccountDto::from_row(&row, state.instance());
            let body = serde_json::to_value(dto).expect("serialize account dto");
            assert_eq!(body["display_name"], "Emoji :nsfw: Fan");
            assert_eq!(body["emojis"][0]["shortcode"], "nsfw");
            assert_eq!(
                body["emojis"][0]["url"],
                "https://remote.test/emoji/nsfw.png"
            );
        })
        .await;
    }

    #[tokio::test]
    async fn an_actor_update_replaces_the_account_emoji_in_its_dto() {
        with_isolated_state(|store, state| async move {
            let actor_url = "https://remote.test/users/emoji_editor";
            let existing = seed_remote(&store, actor_url).await;
            let document = serde_json::json!({
                "id": actor_url,
                "type": "Person",
                "preferredUsername": "emoji_editor",
                "name": "Editor :nsfw:",
                "summary": "<p>bio :nsfw:</p>",
                "tag": [
                    {"type": "Emoji", "name": "nsfw", "icon": {"type": "Image", "url": "https://remote.test/emoji/nsfw.png"}}
                ]
            });
            let activity = Activity::new(ActivityKind::Update, actor_url.to_owned(), document);

            ingest_activity(&state, &activity)
                .await
                .expect("ingest actor update");
            let row = accounts::by_uri(store.pool(), actor_url)
                .await
                .expect("lookup")
                .expect("stored account");
            assert_eq!(row.id, existing.id, "the seeded account is updated in place");
            assert_eq!(
                row.emojis,
                serde_json::json!([{
                    "shortcode": "nsfw",
                    "url": "https://remote.test/emoji/nsfw.png"
                }])
            );
            let body = serde_json::to_value(crate::dto::AccountDto::from_row(
                &row,
                state.instance(),
            ))
            .expect("serialize account dto");
            assert_eq!(body["display_name"], "Editor :nsfw:");
            assert_eq!(
                body["note"].as_str(),
                Some("<p>bio :nsfw:</p>"),
                "the bio keeps its shortcode for the client to replace"
            );
            assert_eq!(body["emojis"][0]["shortcode"], "nsfw");
            assert_eq!(
                body["emojis"][0]["url"],
                "https://remote.test/emoji/nsfw.png"
            );

            let actor = Actor::from_json(&serde_json::json!({
                "id": actor_url,
                "type": "Person",
                "preferredUsername": "emoji_editor",
                "name": "Editor",
                "summary": "<p>bio</p>"
            }))
            .expect("parse refreshed actor");
            let (changed, refreshed) = apply_actor_refresh(&state, &row, &actor)
                .await
                .expect("apply actor refresh");
            assert!(changed.contains(&"emojis".to_owned()));
            assert_eq!(refreshed.emojis, serde_json::json!([]));
        })
        .await;
    }

    #[tokio::test]
    async fn an_actor_update_stores_profile_details_and_blurhashes() {
        with_isolated_state(|store, state| async move {
            let actor_url = "https://remote.test/users/detail_editor";
            seed_remote(&store, actor_url).await;
            let document = serde_json::json!({
                "id": actor_url,
                "type": "Person",
                "preferredUsername": "detail_editor",
                "name": "Detail Editor",
                "language": "ja-JP",
                "location": "Kyoto",
                "birthday": "2000-01-01",
                "icon": {
                    "type": "Image",
                    "url": "https://remote.test/avatar.png",
                    "blurhash": "LEHV6nWB2yk8pyo0adR*.7kCMdnj"
                },
                "image": {
                    "type": "Image",
                    "url": "https://remote.test/banner.png",
                    "blurhash": "L6PZfSi_.AyE_3t7t7R**0o#DgR4"
                }
            });
            let activity = Activity::new(ActivityKind::Update, actor_url.to_owned(), document);
            ingest_activity(&state, &activity)
                .await
                .expect("ingest actor update");

            let row = accounts::by_uri(store.pool(), actor_url)
                .await
                .expect("lookup")
                .expect("stored account");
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
            let body =
                serde_json::to_value(crate::dto::AccountDto::from_row(&row, state.instance()))
                    .expect("serialize account dto");
            assert_eq!(body["language"], "ja-JP");
            assert_eq!(body["location"], "Kyoto");
            assert_eq!(body["birthday"], "2000-01-01");
            assert_eq!(body["avatar_blurhash"], "LEHV6nWB2yk8pyo0adR*.7kCMdnj");
            assert_eq!(body["banner_blurhash"], "L6PZfSi_.AyE_3t7t7R**0o#DgR4");

            let refreshed = Actor::from_json(&serde_json::json!({
                "id": actor_url,
                "type": "Person",
                "preferredUsername": "detail_editor",
                "name": "Detail Editor"
            }))
            .expect("parse actor without details");
            let (changed, kept) = apply_actor_refresh(&state, &row, &refreshed)
                .await
                .expect("apply actor refresh without details");
            assert!(!changed.contains(&"language".to_owned()));
            assert_eq!(kept.language.as_deref(), Some("ja-JP"));
            assert_eq!(
                kept.avatar_blurhash.as_deref(),
                Some("LEHV6nWB2yk8pyo0adR*.7kCMdnj")
            );
        })
        .await;
    }

    #[tokio::test]
    async fn an_actor_update_and_refresh_carry_roles_and_keep_them_when_omitted() {
        with_isolated_state(|store, state| async move {
            let actor_url = "https://remote.test/users/role_editor";
            let existing = seed_remote(&store, actor_url).await;
            let document = serde_json::json!({
                "id": actor_url,
                "type": "Person",
                "preferredUsername": "role_editor",
                "name": "Role Editor",
                "roles": [{
                    "id": "r1",
                    "name": "1年生",
                    "color": null,
                    "iconUrl": null,
                    "description": "Misskey.ioを使い始めて0年経過",
                    "displayOrder": 0
                }],
                "badgeRoles": [{
                    "id": "r1",
                    "name": "1年生",
                    "color": null,
                    "iconUrl": null,
                    "description": "Misskey.ioを使い始めて0年経過",
                    "displayOrder": 0
                }]
            });
            let activity = Activity::new(ActivityKind::Update, actor_url.to_owned(), document);

            ingest_activity(&state, &activity)
                .await
                .expect("ingest actor update");
            let row = accounts::by_uri(store.pool(), actor_url)
                .await
                .expect("lookup")
                .expect("stored account");
            assert_eq!(row.id, existing.id);
            assert_eq!(
                row.roles,
                serde_json::json!([{
                    "name": "1年生",
                    "color": null,
                    "icon_url": null,
                    "description": "Misskey.ioを使い始めて0年経過",
                    "badge": true
                }])
            );
            let body =
                serde_json::to_value(crate::dto::AccountDto::from_row(&row, state.instance()))
                    .expect("serialize account dto");
            assert_eq!(body["roles"][0]["name"], "1年生");
            assert_eq!(body["roles"][0]["badge"], true);

            let refreshed = Actor::from_json(&serde_json::json!({
                "id": actor_url,
                "type": "Person",
                "preferredUsername": "role_editor",
                "name": "Role Editor",
                "roles": [{
                    "id": "r2",
                    "name": "Member",
                    "color": "#abc",
                    "iconUrl": "https://remote.test/roles/member.png",
                    "description": "plain",
                    "displayOrder": 1
                }]
            }))
            .expect("parse refreshed actor");
            let (changed, updated) = apply_actor_refresh(&state, &row, &refreshed)
                .await
                .expect("apply actor refresh");
            assert!(changed.contains(&"roles".to_owned()));
            assert_eq!(updated.roles[0]["name"], "Member");
            assert_eq!(updated.roles[0]["badge"], false);

            let without_roles = Actor::from_json(&serde_json::json!({
                "id": actor_url,
                "type": "Person",
                "preferredUsername": "role_editor",
                "name": "Role Editor"
            }))
            .expect("parse actor without roles");
            let (changed, kept) = apply_actor_refresh(&state, &updated, &without_roles)
                .await
                .expect("apply actor refresh without roles");
            assert!(!changed.contains(&"roles".to_owned()));
            assert_eq!(
                kept.roles, updated.roles,
                "an actor document without roles leaves the stored roles alone"
            );
        })
        .await;
    }

    #[tokio::test]
    async fn a_document_attachment_ingests_as_an_unknown_file() {
        with_isolated_state(|store, state| async move {
            let author = seed_remote(&store, "https://remote.test/users/mallory").await;
            let note_uri = format!("https://remote.test/notes/{}", Id::new());
            let note = serde_json::json!({
                "id": note_uri,
                "type": "Note",
                "published": "2026-01-01T00:00:00Z",
                "content": "<p>a paper</p>",
                "attachment": [{
                    "type": "Document",
                    "url": "https://remote.test/media/paper.pdf",
                    "name": "the paper",
                    "width": 612,
                    "height": 792,
                    "blurhash": "LEHV6nWB2yk8pyo0adR*.7kCMdnj"
                }]
            });

            ingest_note(&state, &author, &note)
                .await
                .expect("ingest note");
            let row = statuses::by_uri(store.pool(), &note_uri)
                .await
                .expect("lookup")
                .expect("stored status");
            let dto = crate::statuses::dto(&state, &row, None)
                .await
                .expect("build status dto");
            let body = serde_json::to_value(dto).expect("serialize status dto");

            assert_eq!(body["media_attachments"][0]["type"], "unknown");
            assert_eq!(
                body["media_attachments"][0]["url"],
                "https://remote.test/media/paper.pdf"
            );
            assert_eq!(body["media_attachments"][0]["description"], "the paper");
            assert_eq!(
                body["media_attachments"][0]["blurhash"],
                "LEHV6nWB2yk8pyo0adR*.7kCMdnj"
            );
        })
        .await;
    }

    #[tokio::test]
    async fn a_misskey_document_attachment_ingests_with_its_declared_media_type() {
        with_isolated_state(|store, state| async move {
            let author = seed_remote(&store, "https://misskey.test/users/coffee").await;
            let note_uri = format!("https://misskey.test/notes/{}", Id::new());
            let note = serde_json::json!({
                "id": note_uri,
                "type": "Note",
                "published": "2026-01-01T00:00:00Z",
                "content": "<p>a picture</p>",
                "attachment": [{
                    "type": "Document",
                    "mediaType": "image/webp",
                    "url": "https://misskey.test/files/abc.webp",
                    "name": "the picture",
                    "width": 1280,
                    "height": 720
                }]
            });

            ingest_note(&state, &author, &note)
                .await
                .expect("ingest note");
            let row = statuses::by_uri(store.pool(), &note_uri)
                .await
                .expect("lookup")
                .expect("stored status");
            let stored = media::by_status(store.pool(), &row.id)
                .await
                .expect("read media");
            assert_eq!(stored.len(), 1);
            assert_eq!(stored[0].content_type, "image/webp");
            let dto = crate::statuses::dto(&state, &row, None)
                .await
                .expect("build status dto");
            let body = serde_json::to_value(dto).expect("serialize status dto");

            assert_eq!(body["media_attachments"][0]["type"], "image");
            assert_eq!(
                body["media_attachments"][0]["url"],
                "https://misskey.test/files/abc.webp"
            );
            assert_eq!(body["media_attachments"][0]["description"], "the picture");
        })
        .await;
    }

    #[tokio::test]
    async fn an_update_without_a_question_clears_the_stored_poll() {
        with_isolated_state(|store, state| async move {
            let author = seed_remote(&store, "https://remote.test/users/mallory").await;
            let question_uri = format!("https://remote.test/questions/{}", Id::new());
            let question = serde_json::json!({
                "id": question_uri,
                "type": "Question",
                "published": "2026-01-01T00:00:00Z",
                "content": "<p>which?</p>",
                "to": ["https://www.w3.org/ns/activitystreams#Public"],
                "oneOf": [
                    {"type": "Note", "name": "yes", "replies": {"type": "Collection", "totalItems": 3}},
                    {"type": "Note", "name": "no", "replies": {"type": "Collection", "totalItems": 2}}
                ],
                "votersCount": 5
            });
            ingest_note(&state, &author, &question)
                .await
                .expect("ingest question");
            let row = statuses::by_uri(store.pool(), &question_uri)
                .await
                .expect("lookup")
                .expect("stored status");
            let poll = polls::by_status(store.pool(), &row.id)
                .await
                .expect("read poll")
                .expect("question became a poll");

            let activity = Activity::new(
                ActivityKind::Update,
                author.uri.clone().unwrap(),
                serde_json::json!({
                    "id": question_uri,
                    "type": "Note",
                    "content": "<p>never mind</p>",
                    "to": ["https://www.w3.org/ns/activitystreams#Public"]
                }),
            );
            ingest_activity(&state, &activity)
                .await
                .expect("ingest poll-less update");

            assert!(
                polls::by_status(store.pool(), &row.id)
                    .await
                    .expect("read poll")
                    .is_none(),
                "a note that no longer asks a question has no poll"
            );
            assert!(
                polls::tally_counts(store.pool(), &poll.id)
                    .await
                    .expect("read tallies")
                    .is_empty(),
                "the withdrawn poll's tallies go with it"
            );
        })
        .await;
    }

    #[tokio::test]
    async fn an_ingested_question_becomes_a_read_only_poll_with_the_peers_counts() {
        with_isolated_state(|store, state| async move {
            let author = seed_remote(&store, "https://remote.test/users/mallory").await;
            let question_uri = format!("https://remote.test/questions/{}", Id::new());
            let question = serde_json::json!({
                "id": question_uri,
                "type": "Question",
                "published": "2026-01-01T00:00:00Z",
                "content": "<p>which?</p>",
                "to": ["https://www.w3.org/ns/activitystreams#Public"],
                "oneOf": [
                    {"type": "Note", "name": "yes", "replies": {"type": "Collection", "totalItems": 3}},
                    {"type": "Note", "name": "no", "replies": {"type": "Collection", "totalItems": 2}}
                ],
                "endTime": "2030-01-01T00:00:00Z",
                "votersCount": 5
            });

            ingest_note(&state, &author, &question)
                .await
                .expect("ingest question");
            let row = statuses::by_uri(store.pool(), &question_uri)
                .await
                .expect("lookup")
                .expect("stored status");
            let poll = polls::by_status(store.pool(), &row.id)
                .await
                .expect("read poll")
                .expect("question became a poll");
            assert!(!poll.local);
            assert!(!poll.multiple);
            assert_eq!(poll.options.0, vec!["yes".to_owned(), "no".to_owned()]);
            assert_eq!(poll.voters_count, 5);
            let counts = polls::tally_counts(store.pool(), &poll.id)
                .await
                .expect("read tallies");
            assert_eq!(counts.len(), 2);
            assert_eq!((counts[0].option_index, counts[0].votes), (0, 3));
            assert_eq!((counts[1].option_index, counts[1].votes), (1, 2));

            let updated = serde_json::json!({
                "id": question_uri,
                "type": "Question",
                "content": "<p>still which?</p>",
                "to": ["https://www.w3.org/ns/activitystreams#Public"],
                "oneOf": [
                    {"type": "Note", "name": "yes", "replies": {"type": "Collection", "totalItems": 1}},
                    {"type": "Note", "name": "no", "replies": {"type": "Collection", "totalItems": 4}}
                ],
                "endTime": "2030-01-01T00:00:00Z",
                "votersCount": 5
            });
            let activity = Activity::new(
                ActivityKind::Update,
                author.uri.clone().unwrap(),
                updated,
            );
            ingest_activity(&state, &activity)
                .await
                .expect("ingest poll update");

            let counts = polls::tally_counts(store.pool(), &poll.id)
                .await
                .expect("read tallies");
            assert_eq!(counts.len(), 2);
            assert_eq!((counts[0].option_index, counts[0].votes), (0, 1));
            assert_eq!((counts[1].option_index, counts[1].votes), (1, 4));
        })
        .await;
    }

    #[tokio::test]
    async fn an_update_refreshes_a_remote_note_and_stamps_the_edit() {
        with_isolated_state(|store, state| async move {
            let author = seed_remote(&store, "https://remote.test/users/mallory").await;
            let note_uri = format!("https://remote.test/notes/{}", Id::new());
            let original = serde_json::json!({
                "id": note_uri,
                "type": "Note",
                "to": ["https://www.w3.org/ns/activitystreams#Public"],
                "content": "<p>before</p>"
            });
            ingest_note(&state, &author, &original)
                .await
                .expect("ingest note");

            let edited = serde_json::json!({
                "id": note_uri,
                "type": "Note",
                "summary": "cw",
                "sensitive": true,
                "content": "<p>after</p>"
            });
            let activity = Activity::new(ActivityKind::Update, author.uri.clone().unwrap(), edited);
            ingest_activity(&state, &activity)
                .await
                .expect("ingest update");

            let row = statuses::by_uri(store.pool(), &note_uri)
                .await
                .expect("lookup")
                .expect("stored status");
            assert_eq!(row.content, "after");
            assert!(row.content_html.contains("<p>after</p>"));
            assert!(row.sensitive);
            assert_eq!(row.spoiler_text, "cw");
            assert!(row.edited_at.is_some());
            assert_eq!(row.visibility, "public");
        })
        .await;
    }

    #[tokio::test]
    async fn an_ingested_note_persists_its_language_and_serves_it_in_the_dto() {
        with_isolated_state(|store, state| async move {
            let author = seed_remote(&store, "https://remote.test/users/mallory").await;
            let note_uri = format!("https://remote.test/notes/{}", Id::new());
            let note = serde_json::json!({
                "id": note_uri,
                "type": "Note",
                "published": "2026-01-01T00:00:00Z",
                "content": "<p>こんにちは</p>",
                "contentMap": { "ja": "<p>こんにちは</p>" }
            });
            ingest_note(&state, &author, &note)
                .await
                .expect("ingest note with contentMap");
            let row = statuses::by_uri(store.pool(), &note_uri)
                .await
                .expect("lookup")
                .expect("stored status");
            assert_eq!(row.language.as_deref(), Some("ja"));

            let dto = crate::statuses::dto(&state, &row, None)
                .await
                .expect("build status dto");
            let body = serde_json::to_value(dto).expect("serialize status dto");
            assert_eq!(body["language"], "ja");
        })
        .await;
    }

    #[tokio::test]
    async fn a_note_update_and_refresh_move_language_without_clearing_it() {
        with_isolated_state(|store, state| async move {
            let author = seed_remote(&store, "https://remote.test/users/mallory").await;
            let note_uri = format!("https://remote.test/notes/{}", Id::new());
            let original = serde_json::json!({
                "id": note_uri,
                "type": "Note",
                "attributedTo": author.uri.clone().unwrap(),
                "published": "2026-01-01T00:00:00Z",
                "content": "<p>hello</p>",
                "language": "en-US"
            });
            ingest_note(&state, &author, &original)
                .await
                .expect("ingest note");
            let first = statuses::by_uri(store.pool(), &note_uri)
                .await
                .expect("lookup")
                .expect("stored status");
            assert_eq!(first.language.as_deref(), Some("en-US"));

            let edited = serde_json::json!({
                "id": note_uri,
                "type": "Note",
                "attributedTo": author.uri.clone().unwrap(),
                "published": "2026-01-01T00:00:00Z",
                "content": "<p>hello</p>",
                "language": "zh-Hans"
            });
            let activity = Activity::new(ActivityKind::Update, author.uri.clone().unwrap(), edited);
            ingest_activity(&state, &activity)
                .await
                .expect("ingest language update");
            let updated = statuses::by_uri(store.pool(), &note_uri)
                .await
                .expect("lookup")
                .expect("updated status");
            assert_eq!(updated.language.as_deref(), Some("zh-Hans"));

            let budget = crate::backfill::Budget::start(std::time::Duration::from_secs(1));
            let quote_fetch = crate::quote::QuoteFetch::Follow {
                signer: None,
                budget: &budget,
            };
            let tagless = serde_json::json!({
                "id": note_uri,
                "type": "Note",
                "attributedTo": author.uri.clone().unwrap(),
                "published": "2026-01-01T00:00:00Z",
                "content": "<p>hello</p>"
            });
            refresh_note(&state, &author, &tagless, quote_fetch)
                .await
                .expect("refresh without a language");
            let kept = statuses::by_uri(store.pool(), &note_uri)
                .await
                .expect("lookup")
                .expect("refreshed status");
            assert_eq!(
                kept.language.as_deref(),
                Some("zh-Hans"),
                "a refresh without language must keep the stored tag"
            );

            let retagged = serde_json::json!({
                "id": note_uri,
                "type": "Note",
                "attributedTo": author.uri.clone().unwrap(),
                "published": "2026-01-01T00:00:00Z",
                "content": "<p>hello</p>",
                "contentMap": { "ko": "<p>hello</p>" }
            });
            refresh_note(&state, &author, &retagged, quote_fetch)
                .await
                .expect("refresh with a new language");
            let moved = statuses::by_uri(store.pool(), &note_uri)
                .await
                .expect("lookup")
                .expect("retagged status");
            assert_eq!(
                moved.language.as_deref(),
                Some("ko"),
                "a language change alone refreshes the stored tag"
            );
        })
        .await;
    }

    #[tokio::test]
    async fn an_update_refreshes_a_remote_profile() {
        with_isolated_state(|store, state| async move {
            let author = seed_remote(&store, "https://remote.test/users/mallory").await;
            let uri = author.uri.clone().unwrap();
            let document = serde_json::json!({
                "id": uri,
                "type": "Person",
                "preferredUsername": "mallory",
                "name": "New Name",
                "summary": "<p>new bio</p>",
                "icon": {"type": "Image", "url": "https://remote.test/avatar.png"},
                "image": {"type": "Image", "url": "https://remote.test/header.png"},
                "inbox": "https://remote.test/users/mallory/inbox"
            });
            let activity = Activity::new(ActivityKind::Update, uri, document);

            ingest_activity(&state, &activity)
                .await
                .expect("ingest update");

            let row = accounts::by_uri(store.pool(), author.uri.as_deref().unwrap())
                .await
                .expect("lookup")
                .expect("stored account");
            assert_eq!(row.display_name, "New Name");
            assert!(row.note.contains("new bio"));
            assert_eq!(
                row.avatar_url.as_deref(),
                Some("https://remote.test/avatar.png")
            );
            assert_eq!(
                row.header_url.as_deref(),
                Some("https://remote.test/header.png")
            );
        })
        .await;
    }

    #[tokio::test]
    async fn deleting_a_remote_actor_soft_deletes_its_statuses_but_keeps_the_account() {
        with_isolated_state(|store, state| async move {
            let author = seed_remote(&store, "https://remote.test/users/mallory").await;
            let uri = author.uri.clone().unwrap();
            let first = format!("https://remote.test/notes/{}", Id::new());
            let second = format!("https://remote.test/notes/{}", Id::new());
            for note_uri in [&first, &second] {
                ingest_note(
                    &state,
                    &author,
                    &serde_json::json!({
                        "id": note_uri,
                        "type": "Note",
                        "content": "<p>gone soon</p>"
                    }),
                )
                .await
                .expect("ingest note");
            }

            let activity = Activity::new(ActivityKind::Delete, uri.clone(), uri.clone());
            ingest_activity(&state, &activity)
                .await
                .expect("ingest delete");

            assert!(statuses::by_uri(store.pool(), &first)
                .await
                .expect("lookup")
                .is_none());
            assert!(statuses::by_uri(store.pool(), &second)
                .await
                .expect("lookup")
                .is_none());
            assert!(accounts::by_uri(store.pool(), &uri)
                .await
                .expect("lookup")
                .is_some());
        })
        .await;
    }

    #[tokio::test]
    async fn deleting_a_remote_note_spares_its_siblings() {
        with_isolated_state(|store, state| async move {
            let author = seed_remote(&store, "https://remote.test/users/mallory").await;
            let gone = format!("https://remote.test/notes/{}", Id::new());
            let kept = format!("https://remote.test/notes/{}", Id::new());
            for note_uri in [&gone, &kept] {
                ingest_note(
                    &state,
                    &author,
                    &serde_json::json!({
                        "id": note_uri,
                        "type": "Note",
                        "content": "<p>x</p>"
                    }),
                )
                .await
                .expect("ingest note");
            }

            let activity = Activity::new(
                ActivityKind::Delete,
                author.uri.clone().unwrap(),
                gone.clone(),
            );
            ingest_activity(&state, &activity)
                .await
                .expect("ingest delete");

            assert!(statuses::by_uri(store.pool(), &gone)
                .await
                .expect("lookup")
                .is_none());
            assert!(statuses::by_uri(store.pool(), &kept)
                .await
                .expect("lookup")
                .is_some());
        })
        .await;
    }

    #[tokio::test]
    async fn an_inbound_block_stops_delivery_to_the_blocking_host() {
        with_isolated_state(|store, state| async move {
            let blocker = seed_remote(&store, "https://blocked.test/users/mallory").await;
            let local = accounts::insert(
                store.pool(),
                &accounts::NewAccount {
                    username: "alice",
                    display_name: "Alice",
                    note: "",
                    bot: false,
                    locked: false,
                },
            )
            .await
            .expect("insert local account");
            let activity = Activity::new(
                ActivityKind::Block,
                blocker.uri.clone().unwrap(),
                "https://social.test/users/alice",
            );

            ingest_activity(&state, &activity)
                .await
                .expect("ingest block");

            let document = serde_json::json!({
                "id": format!("https://social.test/users/alice/statuses/{}", Id::new()),
                "type": "Create",
                "actor": "https://social.test/users/alice",
                "object": {"id": "https://social.test/users/alice/statuses/1"}
            });
            let inboxes = vec![
                "https://blocked.test/users/mallory/inbox".to_owned(),
                "https://open.test/inbox".to_owned(),
            ];
            assert_eq!(
                nodus_server_store::delivery::enqueue(store.pool(), &local.id, &document, &inboxes)
                    .await
                    .expect("enqueue"),
                1
            );
            let pending = nodus_server_store::delivery::pending(store.pool(), 10)
                .await
                .expect("pending");
            assert_eq!(pending.len(), 1);
            assert_eq!(pending[0].inbox_url, "https://open.test/inbox");
        })
        .await;
    }

    #[tokio::test]
    async fn a_flag_opens_a_federation_report() {
        with_isolated_state(|store, state| async move {
            let reporter = seed_remote(&store, "https://remote.test/users/mallory").await;
            let target = seed_remote(&store, "https://remote.test/users/spammer").await;
            let value = serde_json::json!({
                "id": "https://remote.test/reports/1",
                "type": "Flag",
                "actor": reporter.uri.clone().unwrap(),
                "content": "spam &amp; abuse",
                "object": [target.uri.clone().unwrap()]
            });
            let activity = super::flag_activity(&value).expect("flag parsed");

            ingest_activity(&state, &activity)
                .await
                .expect("ingest flag");
            ingest_activity(&state, &activity)
                .await
                .expect("ingest replayed flag");

            let reports = nodus_server_store::moderation::reports(
                store.pool(),
                &nodus_server_store::moderation::ReportFilter {
                    category: Some("federation"),
                    limit: 10,
                    ..Default::default()
                },
            )
            .await
            .expect("read reports");
            assert_eq!(
                reports.len(),
                1,
                "a replayed flag must not open a second report"
            );
            assert_eq!(reports[0].account_id.as_deref(), Some(reporter.id.as_str()));
            assert_eq!(reports[0].target_account_id, target.id);
            assert_eq!(reports[0].comment, "spam & abuse");
        })
        .await;
    }

    async fn seed_local_poll(
        store: &Store,
        options: &[&str],
        multiple: bool,
        hide_totals: bool,
    ) -> (AccountRow, StatusRow, String) {
        let username = format!("ada_{}", Id::new());
        let account = accounts::insert(
            store.pool(),
            &accounts::NewAccount {
                username: &username,
                display_name: &username,
                note: "",
                bot: false,
                locked: false,
            },
        )
        .await
        .expect("insert local account");
        let status_id = Id::new().to_string();
        let options: Vec<String> = options.iter().map(|option| (*option).to_owned()).collect();
        let poll_id = format!("{status_id}:poll");
        let row = statuses::create_with_poll(
            store.pool(),
            &statuses::NewStatus {
                id: &status_id,
                account_id: &account.id,
                content: "which one",
                content_html: "<p>which one</p>",
                content_source: Some("which one"),
                content_format: "html",
                spoiler_text: "",
                visibility: "public",
                sensitive: false,
                in_reply_to_id: None,
                in_reply_to_account_id: None,
                reblog_of_id: None,
                language: Some("en"),
            },
            &[],
            &[],
            &[],
            Some(&polls::NewPoll {
                id: &poll_id,
                status_id: &status_id,
                options: &options,
                multiple,
                hide_totals,
                expires_at: Some(chrono::Utc::now() + chrono::Duration::hours(1)),
            }),
        )
        .await
        .expect("insert status and poll");
        (account, row, poll_id)
    }

    #[tokio::test]
    async fn a_local_event_note_carries_location_and_event_times() {
        with_isolated_state(|store, state| async move {
            let username = format!("event_{}", Id::new());
            let account = accounts::insert(
                store.pool(),
                &accounts::NewAccount {
                    username: &username,
                    display_name: &username,
                    note: "",
                    bot: false,
                    locked: false,
                },
            )
            .await
            .expect("insert local account");
            let status_id = Id::new().to_string();
            let start_time = chrono::DateTime::parse_from_rfc3339("2026-07-01T18:00:00Z")
                .expect("start")
                .with_timezone(&chrono::Utc);
            let end_time = chrono::DateTime::parse_from_rfc3339("2026-07-01T20:00:00Z")
                .expect("end")
                .with_timezone(&chrono::Utc);
            let details = StatusDetails {
                place: Some(StatusPlace {
                    name: "People's Park".to_owned(),
                    latitude: Some(52.5),
                    longitude: Some(13.5),
                    url: Some("https://example.test/park".to_owned()),
                }),
                event: Some(EventWindow {
                    start_time,
                    end_time: Some(end_time),
                }),
                group_id: None,
            };
            let row = statuses::create_with_details(
                store.pool(),
                &statuses::NewStatus {
                    id: &status_id,
                    account_id: &account.id,
                    content: "meet at the park",
                    content_html: "<p>meet at the park</p>",
                    content_source: Some("meet at the park"),
                    content_format: "html",
                    spoiler_text: "",
                    visibility: "public",
                    sensitive: false,
                    in_reply_to_id: None,
                    in_reply_to_account_id: None,
                    reblog_of_id: None,
                    language: Some("en"),
                },
                &[],
                &[],
                &[],
                None,
                &details,
            )
            .await
            .expect("insert status with details");
            let activity = status_activity(&state, &row, &account)
                .await
                .expect("build create");
            let value = activity.to_json();
            let object = &value["object"];
            assert_eq!(
                object["location"],
                json!({
                    "type": "Place",
                    "name": "People's Park",
                    "latitude": 52.5,
                    "longitude": 13.5,
                    "url": "https://example.test/park"
                })
            );
            assert_eq!(object["startTime"], "2026-07-01T18:00:00Z");
            assert_eq!(object["endTime"], "2026-07-01T20:00:00Z");
        })
        .await;
    }

    #[tokio::test]
    async fn an_ingested_note_stores_place_and_event_fields() {
        with_isolated_state(|store, state| async move {
            let author = seed_remote(&store, "https://remote.test/users/mallory").await;
            let note_uri = format!("https://remote.test/notes/{}", Id::new());
            let note = json!({
                "id": note_uri,
                "type": "Note",
                "attributedTo": author.uri.clone().unwrap(),
                "published": "2026-01-01T00:00:00Z",
                "content": "<p>be there</p>",
                "location": {
                    "type": "Place",
                    "name": "Remote Hall",
                    "latitude": 40.7128,
                    "longitude": -74.006,
                    "url": "https://remote.test/hall"
                },
                "startTime": "2026-08-01T10:00:00Z",
                "endTime": "2026-08-01T12:00:00Z"
            });
            ingest_note(&state, &author, &note)
                .await
                .expect("ingest note");
            let row = statuses::by_uri(store.pool(), &note_uri)
                .await
                .expect("lookup")
                .expect("stored status");
            let place = row.place.expect("place stored").0;
            assert_eq!(place.name, "Remote Hall");
            assert_eq!(place.latitude, Some(40.7128));
            assert_eq!(place.longitude, Some(-74.006));
            assert_eq!(place.url.as_deref(), Some("https://remote.test/hall"));
            assert_eq!(
                row.event_start_time
                    .map(|time| time.to_rfc3339_opts(SecondsFormat::Secs, true)),
                Some("2026-08-01T10:00:00Z".to_owned())
            );
            assert_eq!(
                row.event_end_time
                    .map(|time| time.to_rfc3339_opts(SecondsFormat::Secs, true)),
                Some("2026-08-01T12:00:00Z".to_owned())
            );
        })
        .await;
    }

    #[tokio::test]
    async fn a_single_choice_poll_is_a_question_with_one_of() {
        with_isolated_state(|store, state| async move {
            let (account, row, _) = seed_local_poll(&store, &["tea", "coffee"], false, false).await;
            let activity = status_activity(&state, &row, &account)
                .await
                .expect("build create");
            let value = activity.to_json();
            assert_eq!(value["type"], "Create");
            let object = &value["object"];
            assert_eq!(object["type"], "Question");
            assert!(object.get("oneOf").is_some(), "single uses oneOf");
            assert!(object.get("anyOf").is_none(), "single does not use anyOf");
            assert_eq!(
                object["oneOf"][0],
                json!({
                    "id": format!("{}#option-0", status_url(&state, &row)),
                    "type": "Note",
                    "name": "tea",
                    "replies": {"type": "Collection", "totalItems": 0},
                })
            );
            assert_eq!(object["votersCount"], 0);
            assert!(object["endTime"]
                .as_str()
                .is_some_and(|end| end.ends_with('Z')));
            assert_eq!(
                object["to"],
                json!(["https://www.w3.org/ns/activitystreams#Public"])
            );
            assert_eq!(
                object["cc"],
                json!([format!(
                    "https://social.test/users/{}/followers",
                    account.username
                )])
            );
        })
        .await;
    }

    #[tokio::test]
    async fn a_multiple_choice_poll_uses_any_of_and_updates_carry_tallies() {
        with_isolated_state(|store, state| async move {
            let (account, row, poll) =
                seed_local_poll(&store, &["tea", "coffee"], true, false).await;
            let create = status_activity(&state, &row, &account)
                .await
                .expect("build create");
            let value = create.to_json();
            let object = &value["object"];
            assert!(object.get("anyOf").is_some(), "multiple uses anyOf");
            assert!(object.get("oneOf").is_none(), "multiple does not use oneOf");

            let voter = accounts::insert(
                store.pool(),
                &accounts::NewAccount {
                    username: &format!("voter_{}", Id::new()),
                    display_name: "voter",
                    note: "",
                    bot: false,
                    locked: false,
                },
            )
            .await
            .expect("insert voter");
            assert!(polls::vote(store.pool(), &poll, &voter.id, &[1])
                .await
                .expect("vote"));

            let update = status_update(&state, &row, &account)
                .await
                .expect("build update");
            let value = update.to_json();
            assert_eq!(value["type"], "Update");
            let object = &value["object"];
            assert_eq!(object["anyOf"][1]["replies"]["totalItems"], 1);
            assert_eq!(object["anyOf"][0]["replies"]["totalItems"], 0);
            assert_eq!(object["votersCount"], 1);
        })
        .await;
    }

    #[tokio::test]
    async fn an_echoed_question_cannot_take_over_a_local_poll() {
        with_isolated_state(|store, state| async move {
            let (_account, row, _) = seed_local_poll(&store, &["tea", "coffee"], false, false).await;
            let remote = seed_remote(&store, "https://remote.test/users/mallory").await;
            let echoed = json!({
                "id": status_url(&state, &row),
                "type": "Question",
                "attributedTo": "https://remote.test/users/mallory",
                "content": "<p>stolen</p>",
                "published": "2026-01-01T00:00:00Z",
                "oneOf": [
                    {"type": "Note", "name": "stolen", "replies": {"type": "Collection", "totalItems": 9}},
                    {"type": "Note", "name": "also stolen", "replies": {"type": "Collection", "totalItems": 1}},
                ],
            });
            assert!(
                ingest_note(&state, &remote, &echoed).await.is_err(),
                "a remote account cannot own a local status URI"
            );

            let poll = polls::by_status(store.pool(), &row.id)
                .await
                .expect("read poll")
                .expect("poll remains");
            assert!(poll.local, "the poll is still local");
            assert_eq!(poll.options.0, vec!["tea", "coffee"]);
            let status = statuses::by_id(store.pool(), &row.id)
                .await
                .expect("read status")
                .expect("status remains");
            assert_eq!(status.content, "which one");
        })
        .await;
    }

    fn vote_note(note_id: &str, option_uri: &str, actor: &str) -> Value {
        json!({
            "id": note_id,
            "type": "Note",
            "attributedTo": actor,
            "content": "",
            "published": "2026-01-01T00:00:00Z",
            "inReplyTo": option_uri,
        })
    }

    #[tokio::test]
    async fn a_reply_to_an_option_counts_as_a_vote_and_updates_the_tally() {
        with_isolated_state(|store, state| async move {
            let (account, row, poll) =
                seed_local_poll(&store, &["tea", "coffee"], false, false).await;
            let remote = seed_remote(&store, "https://remote.test/users/mallory").await;
            let note_id = "https://remote.test/notes/vote-1";
            let option = format!("{}#option-1", status_url(&state, &row));

            ingest_note(
                &state,
                &remote,
                &vote_note(note_id, &option, "https://remote.test/users/mallory"),
            )
            .await
            .expect("ingest vote");

            let counts = polls::option_counts(store.pool(), &poll)
                .await
                .expect("read option counts");
            assert_eq!(counts.len(), 1);
            assert_eq!(counts[0].option_index, 1);
            assert_eq!(counts[0].votes, 1);
            assert_eq!(
                polls::voters_count(store.pool(), &poll)
                    .await
                    .expect("read voters"),
                1
            );

            let update = status_update(&state, &row, &account)
                .await
                .expect("build update");
            let object = &update.to_json()["object"];
            assert_eq!(object["oneOf"][1]["replies"]["totalItems"], 1);
            assert_eq!(object["oneOf"][0]["replies"]["totalItems"], 0);
            assert_eq!(object["votersCount"], 1);

            assert!(
                statuses::by_uri(store.pool(), note_id)
                    .await
                    .expect("look up vote note")
                    .is_none(),
                "a vote reply must not be stored as a visible reply"
            );
        })
        .await;
    }

    #[tokio::test]
    async fn the_same_actor_voting_twice_is_counted_once() {
        with_isolated_state(|store, state| async move {
            let (_account, row, poll) =
                seed_local_poll(&store, &["tea", "coffee"], false, false).await;
            let remote = seed_remote(&store, "https://remote.test/users/mallory").await;
            let option = format!("{}#option-1", status_url(&state, &row));

            for note_id in [
                "https://remote.test/notes/vote-1",
                "https://remote.test/notes/vote-2",
            ] {
                ingest_note(
                    &state,
                    &remote,
                    &vote_note(note_id, &option, "https://remote.test/users/mallory"),
                )
                .await
                .expect("ingest vote");
            }

            let counts = polls::option_counts(store.pool(), &poll)
                .await
                .expect("read option counts");
            assert_eq!(counts.len(), 1);
            assert_eq!(counts[0].votes, 1, "the second reply must not add a vote");
            assert_eq!(
                polls::voters_count(store.pool(), &poll)
                    .await
                    .expect("read voters"),
                1
            );
        })
        .await;
    }

    #[tokio::test]
    async fn a_vote_after_end_time_is_refused() {
        with_isolated_state(|store, state| async move {
            let (_account, row, poll) =
                seed_local_poll(&store, &["tea", "coffee"], false, false).await;
            sqlx::query("UPDATE poll SET expires_at = $1 WHERE id = $2")
                .bind(chrono::Utc::now() - chrono::Duration::hours(1))
                .bind(&poll)
                .execute(store.pool())
                .await
                .expect("expire poll");
            let remote = seed_remote(&store, "https://remote.test/users/mallory").await;
            let note_id = "https://remote.test/notes/late";
            let option = format!("{}#option-1", status_url(&state, &row));

            ingest_note(
                &state,
                &remote,
                &vote_note(note_id, &option, "https://remote.test/users/mallory"),
            )
            .await
            .expect("ingest a late vote without failing the delivery");

            assert!(
                polls::option_counts(store.pool(), &poll)
                    .await
                    .expect("read option counts")
                    .is_empty(),
                "an expired poll must not take the vote"
            );
            assert!(
                statuses::by_uri(store.pool(), note_id)
                    .await
                    .expect("look up vote note")
                    .is_none(),
                "a refused vote reply is still not a visible reply"
            );
        })
        .await;
    }

    #[tokio::test]
    async fn a_vote_for_an_out_of_range_option_is_refused() {
        with_isolated_state(|store, state| async move {
            let (_account, row, poll) =
                seed_local_poll(&store, &["tea", "coffee"], true, false).await;
            let remote = seed_remote(&store, "https://remote.test/users/mallory").await;
            let note_id = "https://remote.test/notes/range";
            let option = format!("{}#option-9", status_url(&state, &row));

            ingest_note(
                &state,
                &remote,
                &vote_note(note_id, &option, "https://remote.test/users/mallory"),
            )
            .await
            .expect("ingest an out-of-range vote without failing the delivery");

            assert!(
                polls::option_counts(store.pool(), &poll)
                    .await
                    .expect("read option counts")
                    .is_empty(),
                "there is no ninth option to count"
            );
            assert!(
                statuses::by_uri(store.pool(), note_id)
                    .await
                    .expect("look up vote note")
                    .is_none(),
                "a refused vote reply is still not a visible reply"
            );
        })
        .await;
    }

    #[tokio::test]
    async fn a_vote_on_a_remote_poll_object_is_refused() {
        with_isolated_state(|store, state| async move {
            let author = seed_remote(&store, "https://remote.test/users/alice").await;
            let parent = statuses::upsert_remote(
                store.pool(),
                &statuses::NewRemoteStatus {
                    id: &Id::new().to_string(),
                    account_id: &author.id,
                    uri: "https://remote.test/notes/poll",
                    content: "which one",
                    content_html: "<p>which one</p>",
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
            .expect("seed remote poll status");
            let options = vec!["tea".to_owned(), "coffee".to_owned()];
            polls::upsert_remote(
                store.pool(),
                &polls::NewRemotePoll {
                    status_id: &parent.id,
                    options: &options,
                    multiple: false,
                    expires_at: None,
                    voters_count: 5,
                    tallies: &[3, 2],
                },
            )
            .await
            .expect("seed remote poll");
            let voter = seed_remote(&store, "https://remote.test/users/mallory").await;
            let note_id = "https://remote.test/notes/remote-vote";

            ingest_note(
                &state,
                &voter,
                &vote_note(
                    note_id,
                    "https://remote.test/notes/poll#option-1",
                    "https://remote.test/users/mallory",
                ),
            )
            .await
            .expect("ingest a vote for another instance without failing the delivery");

            let poll = polls::by_status(store.pool(), &parent.id)
                .await
                .expect("read remote poll")
                .expect("remote poll remains");
            assert!(!poll.local);
            assert_eq!(
                polls::tally_counts(store.pool(), &poll.id)
                    .await
                    .expect("read remote tallies")
                    .into_iter()
                    .map(|count| (count.option_index, count.votes))
                    .collect::<Vec<_>>(),
                vec![(0, 3), (1, 2)],
                "only the poll's own instance may count votes"
            );
            assert_eq!(
                polls::voters_count(store.pool(), &poll.id)
                    .await
                    .expect("read remote voters"),
                0,
                "a federated poll counts no local votes"
            );
            assert!(
                statuses::by_uri(store.pool(), note_id)
                    .await
                    .expect("look up vote note")
                    .is_none(),
                "a refused vote reply is still not a visible reply"
            );
        })
        .await;
    }

    #[tokio::test]
    async fn an_ordinary_reply_is_still_stored_as_a_reply() {
        with_isolated_state(|store, state| async move {
            let author = seed_remote(&store, "https://remote.test/users/alice").await;
            let parent = statuses::upsert_remote(
                store.pool(),
                &statuses::NewRemoteStatus {
                    id: &Id::new().to_string(),
                    account_id: &author.id,
                    uri: "https://remote.test/notes/parent",
                    content: "hello",
                    content_html: "<p>hello</p>",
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
            .expect("seed parent status");
            let remote = seed_remote(&store, "https://remote.test/users/mallory").await;
            let note_id = "https://remote.test/notes/reply";
            let reply = json!({
                "id": note_id,
                "type": "Note",
                "attributedTo": "https://remote.test/users/mallory",
                "content": "<p>hi</p>",
                "published": "2026-01-01T00:00:00Z",
                "inReplyTo": "https://remote.test/notes/parent",
            });

            ingest_note(&state, &remote, &reply)
                .await
                .expect("ingest ordinary reply");

            let stored = statuses::by_uri(store.pool(), note_id)
                .await
                .expect("look up reply")
                .expect("reply is stored");
            assert_eq!(stored.in_reply_to_id.as_deref(), Some(parent.id.as_str()));
            assert_eq!(
                stored.in_reply_to_account_id.as_deref(),
                Some(author.id.as_str())
            );
        })
        .await;
    }

    #[tokio::test]
    async fn independent_ingests_of_the_same_remote_note_derive_the_same_id() {
        use std::sync::{Arc, Mutex};

        if std::env::var("DATABASE_URL").is_err() {
            return;
        }
        let note_uri = "https://remote.test/notes/deterministic";
        let published = "2026-01-01T00:00:00Z";
        let ids: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
        for _ in 0..2 {
            let ids = Arc::clone(&ids);
            with_isolated_state(move |store, state| async move {
                let remote = seed_remote(&store, "https://remote.test/users/mallory").await;
                let note = serde_json::json!({
                    "id": note_uri,
                    "type": "Note",
                    "attributedTo": "https://remote.test/users/mallory",
                    "published": published,
                    "content": "<p>the same note on every instance</p>"
                });
                ingest_note(&state, &remote, &note)
                    .await
                    .expect("ingest note");
                let stored = statuses::by_uri(store.pool(), note_uri)
                    .await
                    .expect("lookup")
                    .expect("stored status");
                ids.lock().expect("lock ids").push(stored.id);

                let explicit_id = Id::new().to_string();
                let explicit_uri = "https://remote.test/notes/explicit";
                crate::activitypub::ingest_note_with_id(
                    &state,
                    &remote,
                    &serde_json::json!({
                        "id": explicit_uri,
                        "type": "Note",
                        "attributedTo": "https://remote.test/users/mallory",
                        "published": published,
                        "content": "<p>explicit id</p>"
                    }),
                    Some(&explicit_id),
                    crate::quote::QuoteFetch::LocalOnly,
                )
                .await
                .expect("ingest explicit id");
                let explicit_row = statuses::by_uri(store.pool(), explicit_uri)
                    .await
                    .expect("lookup explicit")
                    .expect("stored explicit status");
                assert_eq!(
                    explicit_row.id, explicit_id,
                    "an explicit id still wins over the derived one"
                );
            })
            .await;
        }
        let ids = ids.lock().expect("lock ids");
        assert_eq!(ids.len(), 2, "both isolated ingests ran");
        assert_eq!(
            ids[0], ids[1],
            "two independent ingest calls derive the same remote note id"
        );
        assert_eq!(
            ids[0],
            Id::deterministic(note_uri, 1_767_225_600_000).to_string(),
            "the id is the canonical uri and published-time hash, not random state"
        );
    }

    #[test]
    fn any_attachment_sensitive_detects_flags_and_url_query_param() {
        assert!(!any_attachment_sensitive(&json!({
            "attachment": [{
                "type": "Image",
                "url": "https://misskey.io/files/safe.png"
            }]
        })));
        assert!(any_attachment_sensitive(&json!({
            "attachment": [{
                "type": "Image",
                "url": "https://misskey.io/files/a.png",
                "sensitive": true
            }]
        })));
        assert!(any_attachment_sensitive(&json!({
            "attachment": [{
                "type": "Image",
                "url": "https://misskey.io/files/b.png",
                "isSensitive": true
            }]
        })));
        assert!(any_attachment_sensitive(&json!({
            "attachment": {
                "type": "Image",
                "url": { "href": "https://misskey.io/files/c.png?sensitive=true" }
            }
        })));
        assert!(url_has_sensitive_param(
            "https://misskey.io/files/d.png?foo=1&sensitive=TRUE"
        ));
        assert!(!url_has_sensitive_param(
            "https://misskey.io/files/d.png?sensitive=false"
        ));
    }

    #[test]
    fn all_attachments_sensitive_and_per_attachment_metadata_handle_mixed_and_link_urls() {
        let empty = json!({ "attachment": [] });
        assert!(!all_attachments_sensitive(&empty));

        let single_sensitive = json!({
            "attachment": [{
                "type": "Image",
                "url": "https://misskey.io/files/only.png",
                "sensitive": true
            }]
        });
        assert!(all_attachments_sensitive(&single_sensitive));

        let all_sensitive = json!({
            "attachment": [
                {
                    "type": "Image",
                    "url": "https://misskey.io/files/a.png",
                    "sensitive": true
                },
                {
                    "type": "Image",
                    "url": { "href": "https://misskey.io/files/b.png?sensitive=true" }
                }
            ]
        });
        assert!(all_attachments_sensitive(&all_sensitive));

        let mixed = json!({
            "id": "https://misskey.io/notes/mixed1",
            "type": "Note",
            "attributedTo": "https://misskey.io/users/u1",
            "content": "<p>mixed</p>",
            "attachment": [
                {
                    "type": "Image",
                    "url": { "href": "https://misskey.io/files/safe.png" },
                    "mediaType": "image/png",
                    "blurhash": "LEHV6nWB2yk8pyo0adR*.7kCMdnj"
                },
                {
                    "type": "Image",
                    "url": { "href": "https://misskey.io/files/nsfw.png?sensitive=true" },
                    "mediaType": "image/png",
                    "blurhash": "L6PZfSi_.AyE_3t7t7R**0o#DgR4"
                }
            ]
        });
        assert!(!all_attachments_sensitive(&mixed));
        assert_eq!(
            raw_blurhash(&mixed, "https://misskey.io/files/safe.png"),
            Some("LEHV6nWB2yk8pyo0adR*.7kCMdnj")
        );
        assert_eq!(
            raw_blurhash(&mixed, "https://misskey.io/files/nsfw.png?sensitive=true"),
            Some("L6PZfSi_.AyE_3t7t7R**0o#DgR4")
        );
        assert!(!raw_attachment_sensitive(
            &mixed,
            "https://misskey.io/files/safe.png"
        ));
        assert!(raw_attachment_sensitive(
            &mixed,
            "https://misskey.io/files/nsfw.png?sensitive=true"
        ));
        let note = Note::from_json(&mixed).expect("parse note");
        let parsed = remote_attachments(&note, &mixed);
        assert_eq!(parsed.len(), 2);
        assert!(!parsed[0].sensitive);
        assert_eq!(parsed[0].blurhash, Some("LEHV6nWB2yk8pyo0adR*.7kCMdnj"));
        assert!(parsed[1].sensitive);
        assert_eq!(parsed[1].blurhash, Some("L6PZfSi_.AyE_3t7t7R**0o#DgR4"));
    }

    #[tokio::test]
    async fn an_actor_update_clears_stale_avatar_and_header_refs_when_urls_change() {
        with_isolated_state(|store, state| async move {
            let pool = store.pool();
            let actor_url = "https://remote.test/users/avatar_editor";
            let seeded = seed_remote(&store, actor_url).await;
            accounts::update_remote_profile(
                pool,
                actor_url,
                &accounts::RemoteProfile {
                    avatar_url: Some("https://remote.test/old-avatar.png"),
                    header_url: Some("https://remote.test/old-banner.png"),
                    ..accounts::RemoteProfile::default()
                },
            )
            .await
            .expect("seed old picture urls");
            accounts::set_profile_refs(
                pool,
                &seeded.id,
                Some("stale-avatar/avatar"),
                Some("stale-header/header"),
                Some("stalehash"),
                Some("stalebanner"),
            )
            .await
            .expect("seed stale refs");
            let existing = accounts::by_uri(pool, actor_url)
                .await
                .expect("read actor")
                .expect("actor exists");
            nodus_server_store::pauses::upsert(
                pool,
                &nodus_server_store::pauses::NewDomainPause {
                    domain: "remote.test",
                    reason: "test pause",
                    expires_at: None,
                    created_by: None,
                },
            )
            .await
            .expect("pause test host");
            let actor = Actor::from_json(&serde_json::json!({
                "id": actor_url,
                "type": "Person",
                "preferredUsername": "avatar_editor",
                "name": "Avatar Editor",
                "icon": {"type": "Image", "url": "https://remote.test/new-avatar.png"},
                "image": {"type": "Image", "url": "https://remote.test/new-banner.png"}
            }))
            .expect("parse actor with new pictures");
            let (changed, refreshed) = apply_actor_refresh(&state, &existing, &actor)
                .await
                .expect("apply actor refresh");
            assert!(changed.contains(&"avatar_url".to_owned()));
            assert!(changed.contains(&"header_url".to_owned()));
            assert_eq!(
                refreshed.avatar_url.as_deref(),
                Some("https://remote.test/new-avatar.png")
            );
            assert!(refreshed.avatar_ref.is_none(), "stale ref must be cleared");
            assert!(refreshed.header_ref.is_none(), "stale ref must be cleared");
            assert!(refreshed.avatar_blurhash.is_none());
            assert!(refreshed.banner_blurhash.is_none());
        })
        .await;
    }

    #[tokio::test]
    async fn an_actor_refresh_federates_a_local_avatar_and_persists_its_reference() {
        with_isolated_state(|store, state| async move {
            let pool = store.pool();
            let actor_url = "https://remote.test/users/local_avatar";
            let seeded = seed_remote(&store, actor_url).await;
            let media_id = Id::new().to_string();
            media::insert_federated_asset(
                pool,
                &media_id,
                &seeded.id,
                "https://cdn.remote.test/avatar.png",
                &format!("digest-{media_id}"),
                "image/png",
                1,
                None,
                None,
                None,
            )
            .await
            .expect("insert local media row");
            let local_url = state.instance().url(&format!("/media/{media_id}"));
            let actor = Actor::from_json(&serde_json::json!({
                "id": actor_url,
                "type": "Person",
                "preferredUsername": "local_avatar",
                "name": "Local Avatar",
                "icon": {"type": "Image", "url": local_url}
            }))
            .expect("parse actor with local avatar");
            apply_actor_refresh(&state, &seeded, &actor)
                .await
                .expect("apply actor refresh");
            let mut stored = None;
            for _ in 0..40 {
                if let Some(row) = accounts::by_uri(pool, actor_url).await.expect("read actor") {
                    if row.avatar_ref.as_deref() == Some(media_id.as_str()) {
                        stored = Some(row);
                        break;
                    }
                }
                tokio::time::sleep(std::time::Duration::from_millis(25)).await;
            }
            let row = stored.expect("background asset federation persisted the ref");
            assert_eq!(row.avatar_url.as_deref(), Some(local_url.as_str()));
            assert_eq!(row.avatar_ref.as_deref(), Some(media_id.as_str()));
        })
        .await;
    }

    #[tokio::test]
    async fn reaction_and_local_status_emoji_refs_track_replacements_and_removal() {
        with_isolated_state(|store, state| async move {
            let pool = store.pool();
            let author = accounts::insert(
                pool,
                &accounts::NewAccount {
                    username: "ref_author",
                    display_name: "Ref Author",
                    note: "",
                    bot: false,
                    locked: false,
                },
            )
            .await
            .expect("insert author");
            let reactor = accounts::insert(
                pool,
                &accounts::NewAccount {
                    username: "ref_reactor",
                    display_name: "Ref Reactor",
                    note: "",
                    bot: false,
                    locked: false,
                },
            )
            .await
            .expect("insert reactor");
            let media_id = Id::new().to_string();
            media::insert_federated_asset(
                pool,
                &media_id,
                &author.id,
                "https://cdn.remote.test/blob.png",
                &format!("digest-{media_id}"),
                "image/png",
                1,
                None,
                None,
                None,
            )
            .await
            .expect("insert emoji media");
            sqlx::query(
                "INSERT INTO custom_emoji (shortcode, host, url, visible_in_picker, media_id) \
                 VALUES ('blob', '', $1, true, $2)",
            )
            .bind(state.instance().url(&format!("/media/{media_id}")))
            .bind(&media_id)
            .execute(pool)
            .await
            .expect("insert custom emoji");
            let status_id = Id::new().to_string();
            statuses::create(
                pool,
                &statuses::NewStatus {
                    id: &status_id,
                    account_id: &author.id,
                    content: "hello :blob:",
                    content_html: "<p>hello :blob:</p>",
                    content_source: Some("hello :blob:"),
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

            let emoji_refs: i64 = sqlx::query_scalar(
                "SELECT COUNT(*) FROM media_reference WHERE holder_kind = $1 AND holder_id = $2",
            )
            .bind(media::HOLDER_STATUS_EMOJI)
            .bind(&status_id)
            .fetch_one(pool)
            .await
            .expect("count emoji refs");
            crate::federated_media::record_local_status_emoji_refs(
                &state,
                &author.id,
                &status_id,
                &["hello :blob:"],
            )
            .await;
            let with_emoji: i64 = sqlx::query_scalar(
                "SELECT COUNT(*) FROM media_reference WHERE holder_kind = $1 AND holder_id = $2",
            )
            .bind(media::HOLDER_STATUS_EMOJI)
            .bind(&status_id)
            .fetch_one(pool)
            .await
            .expect("count emoji refs after record");
            assert_eq!(with_emoji, 1);
            assert_eq!(emoji_refs, 0);
            crate::federated_media::record_local_status_emoji_refs(
                &state,
                &author.id,
                &status_id,
                &["hello"],
            )
            .await;
            let without_emoji: i64 = sqlx::query_scalar(
                "SELECT COUNT(*) FROM media_reference WHERE holder_kind = $1 AND holder_id = $2",
            )
            .bind(media::HOLDER_STATUS_EMOJI)
            .bind(&status_id)
            .fetch_one(pool)
            .await
            .expect("count emoji refs after removal");
            assert_eq!(without_emoji, 0, "editing out the emoji releases the ref");

            let reaction_refs = || async {
                sqlx::query_scalar::<_, i64>(
                    "SELECT COUNT(*) FROM media_reference WHERE holder_kind = $1 AND holder_id = $2",
                )
                .bind(media::HOLDER_STATUS_REACTION_EMOJI)
                .bind(&status_id)
                .fetch_one(pool)
                .await
                .unwrap_or(0)
            };
            statuses::set_reaction(pool, &status_id, &reactor.id, ":blob:")
                .await
                .expect("set custom reaction");
            crate::federated_media::refresh_status_reaction_emoji_refs(&state, &status_id).await;
            assert_eq!(reaction_refs().await, 1);
            statuses::set_reaction(pool, &status_id, &reactor.id, "🔥")
                .await
                .expect("replace reaction");
            crate::federated_media::refresh_status_reaction_emoji_refs(&state, &status_id).await;
            assert_eq!(
                reaction_refs().await,
                0,
                "replacing the custom glyph releases its ref"
            );
            statuses::set_reaction(pool, &status_id, &reactor.id, ":blob:")
                .await
                .expect("set custom reaction again");
            crate::federated_media::refresh_status_reaction_emoji_refs(&state, &status_id).await;
            assert_eq!(reaction_refs().await, 1);
            statuses::remove_reaction(pool, &status_id, &reactor.id)
                .await
                .expect("remove reaction");
            crate::federated_media::refresh_status_reaction_emoji_refs(&state, &status_id).await;
            assert_eq!(reaction_refs().await, 0);
        })
        .await;
    }
}
