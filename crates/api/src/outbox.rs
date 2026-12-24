//! Outbound federation: turning what the reader did into activities other instances hear.
//!
//! Two rules hold this together. Nothing is sent from inside a handler, because a peer that
//! is down must not be able to fail a post; and every activity is written down first, so an
//! instance that was unreachable for an hour still learns about the post an hour later.
//! The worker below is the only thing that talks to a peer's inbox.
//!
//! A note on addresses: inbox URLs are validated with `activitypub::validate_remote_url`
//! when an actor document is ingested, and the worker still dials every URL through
//! `remote::outbound_client`, which resolves the host, refuses private addresses unless the
//! operator named it, pins the connection and follows no redirects. A shared inbox lives on
//! a different host from the actor, so the check is per URL rather than against the actor's
//! own origin.

use chrono::Utc;
use nodus_server_core::Id;
use reqwest::header::{HeaderValue, ACCEPT, CONTENT_TYPE};
use serde_json::{json, Value};

use nodus_server_sdk::activitypub::{Activity, ActivityKind};
use nodus_server_store::statuses::StatusRow;

use crate::error::ApiResult;
use crate::state::AppState;

/// How many deliveries one round of the worker takes.
const BATCH: i64 = 20;

/// How often the worker looks for work.
const TICK: std::time::Duration = std::time::Duration::from_secs(20);

/// How long one inbox is given before it counts as failed.
const DELIVERY_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(15);

/// How long one worker owns a claimed delivery. A single attempt is bounded by
/// `DELIVERY_TIMEOUT`, so this leaves ample room for one pass and still frees a crashed
/// worker's row promptly.
const CLAIM_LEASE_SECS: i64 = 60;

/// The actor document URL of a local account, as peers fetch it.
pub fn actor_of(state: &AppState, username: &str, uri: Option<&str>) -> String {
    uri.map_or_else(
        || state.instance().url(&format!("/users/{username}")),
        std::borrow::ToOwned::to_owned,
    )
}

/// Serialises an activity and gives it an id when it needs one.
///
/// Mastodon peers deduplicate by id, so an activity without one is an activity they may act
/// on twice; the id is minted here rather than at the call site so no caller can forget.
fn identified(value: Value, actor: &str, kind: &str) -> Value {
    let mut value = value;
    if let Some(map) = value.as_object_mut() {
        if map.get("id").is_none_or(serde_json::Value::is_null) {
            map.insert(
                "id".to_owned(),
                Value::String(format!("{actor}#{kind}/{}", Id::new())),
            );
        }
    }
    value
}

/// A `Follow`, `Like` or `Announce`: one actor naming one object.
///
/// The id is derived from the relationship rather than minted, because a withdrawal has to
/// name the very activity being withdrawn: a peer matches the `Undo` by its object's id, and
/// a fresh id per attempt would leave the original standing on their side.
fn pointing(kind: ActivityKind, label: &str, actor: &str, object: &str) -> Value {
    let activity = Activity::new(kind, actor, object);
    let mut value = serde_json::to_value(&activity).unwrap_or_else(|_| json!({}));
    if let Some(map) = value.as_object_mut() {
        map.insert(
            "id".to_owned(),
            Value::String(format!("{actor}#{label}/{object}")),
        );
    }
    value
}

/// An `Undo` wrapping another activity, which is how a follow or a favourite is withdrawn.
fn undoing(actor: &str, inner: Value) -> Value {
    let activity = Activity::new(ActivityKind::Undo, actor, inner);
    let value = serde_json::to_value(&activity).unwrap_or_else(|_| json!({}));
    identified(value, actor, "undos")
}

/// Queues an activity for every inbox in `inboxes`.
///
/// Failures are logged rather than returned: the reader's action has already been stored,
/// and a queue that cannot be written is a server problem, not a reason to undo a post.
async fn enqueue(state: &AppState, account_id: &str, activity: Value, inboxes: Vec<String>) {
    enqueue_with(state, account_id, activity, inboxes, false).await;
}

async fn enqueue_with(
    state: &AppState,
    account_id: &str,
    activity: Value,
    inboxes: Vec<String>,
    keep_suspended: bool,
) {
    if inboxes.is_empty() {
        return;
    }
    let queued = if keep_suspended {
        nodus_server_store::delivery::enqueue_ignoring_suspension(
            state.store().pool(),
            account_id,
            &activity,
            &inboxes,
        )
        .await
    } else {
        nodus_server_store::delivery::enqueue(state.store().pool(), account_id, &activity, &inboxes)
            .await
    };
    match queued {
        Ok(queued) => {
            tracing::debug!(inboxes = inboxes.len(), queued, "activity queued");
        }
        Err(error) => {
            tracing::warn!(%error, "could not queue an activity for delivery");
        }
    }
}

/// The followers of a local account who can be reached, and their inboxes.
async fn follower_inboxes(state: &AppState, account_id: &str) -> Vec<String> {
    nodus_server_store::delivery::followers_inboxes(state.store().pool(), account_id)
        .await
        .unwrap_or_default()
}

/// The inboxes of the accounts a post names, so a reply reaches the person replied to.
async fn mention_inboxes(
    state: &AppState,
    row: &nodus_server_store::statuses::StatusRow,
) -> Vec<String> {
    let pool = state.store().pool();
    let mut inboxes = Vec::new();
    for id in nodus_server_store::statuses::mentions_of(pool, &row.id)
        .await
        .unwrap_or_default()
    {
        match nodus_server_store::delivery::inbox_of(pool, &id).await {
            Ok(Some(inbox)) => inboxes.push(inbox),
            Ok(None) => {}
            Err(error) => tracing::warn!(%error, mention = %id, "could not read a mention's inbox"),
        }
    }
    inboxes
}

/// The inboxes a post's activity is addressed to.
///
/// A direct post is delivered to the accounts it names and to nobody else; everything
/// else also reaches the followers the peer knows about. `Create`, `Update` and `Delete`
/// share this list, so a peer told about a post is also told when it changes or goes away.
async fn audience_inboxes(
    state: &AppState,
    account_id: &str,
    row: &nodus_server_store::statuses::StatusRow,
) -> Vec<String> {
    let mut inboxes = if row.visibility == "direct" {
        Vec::new()
    } else {
        follower_inboxes(state, account_id).await
    };
    inboxes.extend(mention_inboxes(state, row).await);
    inboxes.sort_unstable();
    inboxes.dedup();
    inboxes
}

/// Announces a new post to the author's followers.
pub async fn deliver_create(
    state: &AppState,
    account_id: &str,
    row: &nodus_server_store::statuses::StatusRow,
) {
    let account = match state.store().account(account_id).await {
        Ok(Some(account)) => account,
        Ok(None) => return,
        Err(error) => {
            tracing::warn!(%error, "could not read the author of a post");
            return;
        }
    };
    let activity = match crate::activitypub::status_activity(state, row, &account).await {
        Ok(activity) => activity,
        Err(error) => {
            tracing::warn!(error = %error.message(), "could not build a Create activity");
            return;
        }
    };
    let value = match serde_json::to_value(&activity) {
        Ok(value) => identified(
            value,
            &crate::activitypub::actor_url(state, &account),
            "activities",
        ),
        Err(error) => {
            tracing::warn!(%error, "could not serialise a Create activity");
            return;
        }
    };
    let inboxes = audience_inboxes(state, account_id, row).await;
    enqueue(state, account_id, value, inboxes).await;
}

/// Tells the followers that a local profile changed.
///
/// A peer caches the actor document it fetched, so the `Update` carries that document again
/// and no diff. It goes through the same queue as every other activity, which is where the
/// block and pause filters and the retry policy live; coalescing is the queue's, too, so a
/// burst of saves leaves one activity per actor rather than one per field.
pub async fn deliver_actor_update(state: &AppState, account_id: &str) {
    let pool = state.store().pool();
    let Ok(Some(account)) = state.store().account(account_id).await else {
        return;
    };
    let activity = crate::activitypub::actor_update(state, &account);
    let value = match serde_json::to_value(&activity) {
        Ok(value) => value,
        Err(error) => {
            tracing::warn!(%error, "could not serialise an actor Update");
            return;
        }
    };
    let inboxes = follower_inboxes(state, account_id).await;
    if inboxes.is_empty() {
        return;
    }
    match nodus_server_store::delivery::enqueue_actor_update(pool, account_id, &value, &inboxes)
        .await
    {
        Ok(queued) => {
            tracing::debug!(inboxes = inboxes.len(), queued, "actor update queued");
        }
        Err(error) => tracing::warn!(%error, "could not queue an actor Update"),
    }
}

/// Tells everyone who has heard from this actor that it is gone.
///
/// The recipients are the current follower inboxes *and* every inbox the delivery ledger
/// has already reached for this account: an unfollowed peer still caches the actor, and a
/// peer that received a post through a mention was never a follower at all. The activity
/// goes through the normal queue, so blocks, pauses and retries apply exactly as they do
/// to a post.
pub async fn deliver_account_delete(state: &AppState, account_id: &str) {
    let pool = state.store().pool();
    let Ok(Some(account)) = state.store().account(account_id).await else {
        return;
    };
    let actor = crate::activitypub::actor_url(state, &account);
    let activity = Activity::new(ActivityKind::Delete, &actor, actor.as_str());
    let value = match serde_json::to_value(&activity) {
        Ok(value) => identified(value, &actor, "activities"),
        Err(error) => {
            tracing::warn!(%error, "could not serialise an actor Delete");
            return;
        }
    };
    let mut inboxes = follower_inboxes(state, account_id).await;
    match nodus_server_store::delivery::delivered_inboxes(pool, account_id).await {
        Ok(reached) => inboxes.extend(reached),
        Err(error) => tracing::warn!(%error, "could not read the delivery ledger"),
    }
    inboxes.sort_unstable();
    inboxes.dedup();
    enqueue(state, account_id, value, inboxes).await;
}

/// Tells the followers that a post changed.
///
/// Poll tallies move after publication, so the same outbox that carried the `Create`
/// carries the `Update`: one queue, one retry policy, one dedupe rule.
pub async fn deliver_update(
    state: &AppState,
    account_id: &str,
    row: &nodus_server_store::statuses::StatusRow,
) {
    let account = match state.store().account(account_id).await {
        Ok(Some(account)) => account,
        Ok(None) => return,
        Err(error) => {
            tracing::warn!(%error, "could not read the author of an updated post");
            return;
        }
    };
    let activity = match crate::activitypub::status_update(state, row, &account).await {
        Ok(activity) => activity,
        Err(error) => {
            tracing::warn!(error = %error.message(), "could not build an Update activity");
            return;
        }
    };
    let value = match serde_json::to_value(&activity) {
        Ok(value) => identified(
            value,
            &crate::activitypub::actor_url(state, &account),
            "activities",
        ),
        Err(error) => {
            tracing::warn!(%error, "could not serialise an Update activity");
            return;
        }
    };
    let inboxes = audience_inboxes(state, account_id, row).await;
    enqueue(state, account_id, value, inboxes).await;
}

/// Tells the audience of a post that it is gone.
///
/// The recipients are the ones the `Create` went to: a peer holding a private post or a
/// direct message has to hear that it was withdrawn, or its copy outlives ours. Only the
/// audience is told — a peer that never received the post learns nothing from a delete.
pub async fn deliver_delete(
    state: &AppState,
    account_id: &str,
    row: &nodus_server_store::statuses::StatusRow,
) {
    let Ok(Some(account)) = state.store().account(account_id).await else {
        return;
    };
    let actor = crate::activitypub::actor_url(state, &account);
    let object = crate::activitypub::status_url(state, row);
    let activity = Activity::new(
        ActivityKind::Delete,
        &actor,
        json!({
            "id": object,
            "type": "Tombstone",
        }),
    );
    let value = match serde_json::to_value(&activity) {
        Ok(value) => identified(value, &actor, "activities"),
        Err(error) => {
            tracing::warn!(%error, "could not serialise a Delete activity");
            return;
        }
    };
    let inboxes = audience_inboxes(state, account_id, row).await;
    enqueue(state, account_id, value, inboxes).await;
}

/// Tells an account that it was followed, or that the follow was withdrawn.
pub async fn deliver_follow(state: &AppState, account_id: &str, target_id: &str, following: bool) {
    let (Ok(Some(actor_row)), Ok(Some(target))) = (
        state.store().account(account_id).await,
        state.store().account(target_id).await,
    ) else {
        return;
    };
    let actor = crate::activitypub::actor_url(state, &actor_row);
    let object = crate::activitypub::actor_url(state, &target);
    let activity = if following {
        pointing(ActivityKind::Follow, "follows", &actor, &object)
    } else {
        undoing(
            &actor,
            pointing(ActivityKind::Follow, "follows", &actor, &object),
        )
    };
    if let Ok(Some(inbox)) =
        nodus_server_store::delivery::inbox_of(state.store().pool(), target_id).await
    {
        enqueue(state, account_id, activity, vec![inbox]).await;
    }
}

/// Tells a peer that this instance has blocked one of its actors, or that it no longer has.
///
/// `Block` and `Undo(Block)` are the one pair that must reach an inbox even while the
/// actor on the other side is suspended, so they are queued past the suspension filter.
/// The sender has to be a real local account: the delivery row is signed with its key, and
/// the admin who made the decision is the actor named in the activity.
pub async fn deliver_remote_block(
    state: &AppState,
    sender_id: &str,
    sender_username: &str,
    target_actor: &str,
    blocking: bool,
) {
    let pool = state.store().pool();
    let Ok(Some(sender)) = state.store().account(sender_id).await else {
        return;
    };
    let actor = actor_of(state, sender_username, sender.uri.as_deref());
    let Some(inbox) = nodus_server_store::accounts::by_uri(pool, target_actor)
        .await
        .ok()
        .flatten()
        .and_then(|target| target.shared_inbox_url.or(target.inbox_url))
    else {
        tracing::debug!(
            %target_actor,
            "no inbox known for a moderated remote account, nothing to deliver"
        );
        return;
    };
    let block = pointing(ActivityKind::Block, "blocks", &actor, target_actor);
    let activity = if blocking {
        block
    } else {
        undoing(&actor, block)
    };
    enqueue_with(state, sender_id, activity, vec![inbox], true).await;
}

/// The `Follow` that subscribes this instance to a relay, and the `Undo` that ends it.
///
/// The relay is addressed the way Mastodon addresses one: the activity names the relay URL
/// as its object and is posted to that same URL. The id is derived from the pair rather
/// than minted per attempt, because the relay echoes it as the object of its answer and the
/// `Undo` must name the very activity the relay stored.
pub fn relay_follow(actor: &str, relay_uri: &str) -> Value {
    pointing(ActivityKind::Follow, "follows", actor, relay_uri)
}

/// The `Undo` that withdraws a relay subscription's `Follow`.
pub fn relay_undo(actor: &str, relay_uri: &str, follow_id: &str) -> Value {
    undoing(
        actor,
        json!({ "id": follow_id, "type": "Follow", "actor": actor, "object": relay_uri }),
    )
}

/// Queues an already-built relay activity for the relay's inbox.
///
/// The queue is the only delivery path: a relay that is down must not fail the console
/// request, and the worker signs the activity with the subscribing account's key, minting
/// the account's actor identity first when the account has never been fetched.
pub async fn queue_relay(
    state: &AppState,
    account_id: &str,
    activity: &Value,
    relay_uri: &str,
) -> ApiResult<u64> {
    nodus_server_store::delivery::enqueue(
        state.store().pool(),
        account_id,
        activity,
        &[relay_uri.to_owned()],
    )
    .await
    .map_err(Into::into)
}

/// Answers a pending follow request.
pub async fn deliver_follow_response(
    state: &AppState,
    account_id: &str,
    requester_id: &str,
    accepted: bool,
    follow_id: Option<&str>,
) {
    let (Ok(Some(actor_row)), Ok(Some(requester))) = (
        state.store().account(account_id).await,
        state.store().account(requester_id).await,
    ) else {
        return;
    };
    let actor = crate::activitypub::actor_url(state, &actor_row);
    // The object of an Accept is the Follow that asked, not the follower: Mastodon matches
    // the answer to the request by that activity, and a bare actor URL resolves nothing.
    let follower = crate::activitypub::actor_url(state, &requester);
    let kind = if accepted {
        ActivityKind::Accept
    } else {
        ActivityKind::Reject
    };
    let value = follow_answer(kind, &actor, &follower, follow_id);
    if let Ok(Some(inbox)) =
        nodus_server_store::delivery::inbox_of(state.store().pool(), requester_id).await
    {
        enqueue(state, account_id, value, vec![inbox]).await;
    }
}

/// The Accept or Reject that answers a follow, carrying the request it answers.
fn follow_answer(
    kind: ActivityKind,
    actor: &str,
    follower: &str,
    follow_id: Option<&str>,
) -> Value {
    let object = follow_id.map_or_else(
        || json!({ "type": "Follow", "actor": follower, "object": actor }),
        |id| json!({ "id": id, "type": "Follow", "actor": follower, "object": actor }),
    );
    let activity = Activity::new(kind, actor, follower);
    let mut value = serde_json::to_value(&activity).unwrap_or_else(|_| json!({}));
    value["object"] = object;
    identified(
        value,
        actor,
        if kind == ActivityKind::Accept {
            "accepts"
        } else {
            "rejects"
        },
    )
}

/// Tells the author of a post that it was favourited or boosted, or that it was not.
pub async fn deliver_reaction(
    state: &AppState,
    account_id: &str,
    status: &StatusRow,
    kind: ActivityKind,
    active: bool,
) {
    let (Ok(Some(actor_row)), Ok(Some(author))) = (
        state.store().account(account_id).await,
        state.store().account(&status.account_id).await,
    ) else {
        return;
    };
    // Only a remote author has an inbox to tell; a local one already has the row.
    if author.domain.is_none() {
        return;
    }
    let actor = crate::activitypub::actor_url(state, &actor_row);
    // The object of a Like or an Announce is the post, not its author: a remote server can
    // only attach a reaction it can resolve, and an actor URL resolves to nothing.
    let target = crate::activitypub::status_url(state, status);
    let label = if kind == ActivityKind::Like {
        "likes"
    } else {
        "announces"
    };
    let value = if active {
        pointing(kind, label, &actor, &target)
    } else {
        undoing(&actor, pointing(kind, label, &actor, &target))
    };
    if let Ok(Some(inbox)) =
        nodus_server_store::delivery::inbox_of(state.store().pool(), &author.id).await
    {
        enqueue(state, account_id, value, vec![inbox]).await;
    }
}

/// Tells a remote author (or a local post's remote followers) about an `EmojiReact`.
///
/// A reaction on a remote post goes to its remote author's inbox; a reaction on a local
/// post goes to the post's audience plus the reactor's remote followers when the post is
/// public, so a peer holding the original sees the chip too. Local authors already have
/// the row and need no inbox. The activity id is derived from the actor, target and glyph,
/// so a retried request dedupes on `(inbox_url, activity_id)` instead of delivering twice.
pub async fn deliver_emoji_reaction(
    state: &AppState,
    account_id: &str,
    status: &StatusRow,
    reaction: &str,
    active: bool,
) {
    let (Ok(Some(actor_row)), Ok(Some(author))) = (
        state.store().account(account_id).await,
        state.store().account(&status.account_id).await,
    ) else {
        return;
    };
    let mut inboxes = if author.domain.is_some() {
        match nodus_server_store::delivery::inbox_of(state.store().pool(), &author.id).await {
            Ok(Some(inbox)) => vec![inbox],
            _ => Vec::new(),
        }
    } else {
        let mut inboxes = audience_inboxes(state, &status.account_id, status).await;
        if matches!(status.visibility.as_str(), "public" | "unlisted") {
            inboxes.extend(follower_inboxes(state, account_id).await);
        }
        inboxes
    };
    inboxes.sort_unstable();
    inboxes.dedup();
    if inboxes.is_empty() {
        return;
    }
    let actor = crate::activitypub::actor_url(state, &actor_row);
    let target = crate::activitypub::status_url(state, status);
    let inner = emoji_react(&actor, &target, reaction);
    let value = if active {
        inner
    } else {
        undo_emoji_react(&actor, &inner)
    };
    enqueue(state, account_id, value, inboxes).await;
}

/// One `EmojiReact` activity carrying its glyph in `content`.
fn emoji_react(actor: &str, target: &str, reaction: &str) -> Value {
    let mut activity = Activity::new(ActivityKind::EmojiReact, actor, target);
    activity
        .extra
        .insert("content".to_owned(), Value::String(reaction.to_owned()));
    let mut value = serde_json::to_value(&activity).unwrap_or_else(|_| json!({}));
    if let Some(map) = value.as_object_mut() {
        map.insert(
            "id".to_owned(),
            Value::String(format!("{actor}#emoji-reacts/{target}/{reaction}")),
        );
    }
    value
}

/// An `Undo` wrapping the exact `EmojiReact` it withdraws; its id is derived from the
/// wrapped activity's id so a repeated removal dedupes as well.
fn undo_emoji_react(actor: &str, inner: &Value) -> Value {
    let activity = Activity::new(ActivityKind::Undo, actor, inner.clone());
    let mut value = serde_json::to_value(&activity).unwrap_or_else(|_| json!({}));
    if let Some(map) = value.as_object_mut() {
        let inner_id = inner
            .get("id")
            .and_then(Value::as_str)
            .unwrap_or("reaction");
        map.insert(
            "id".to_owned(),
            Value::String(format!("{actor}#undoes/{inner_id}")),
        );
    }
    value
}

/// Why one delivery attempt failed.
///
/// The status is kept apart from the message because retrying is a decision about the
/// status: a peer that rejected our signature answers the same way forever, while a peer
/// that is down may be up in a minute. `None` means the request never got an answer at all
/// (DNS, connect, TLS, timeout), which is the retryable case.
struct DeliveryFailure {
    status: Option<u16>,
    message: String,
}

impl DeliveryFailure {
    fn network(message: impl Into<String>) -> Self {
        Self {
            status: None,
            message: message.into(),
        }
    }

    /// Whether another attempt could plausibly succeed.
    ///
    /// 408 and 429 name a temporary condition even though they are 4xx; every other 4xx is
    /// the peer saying the request itself is wrong — a refused signature, a missing actor,
    /// a forbidden inbox — and will be said again. 5xx and a request that never got an
    /// answer are the peer being unwell, which is exactly what the queue exists for.
    fn retryable(&self) -> bool {
        match self.status {
            None => true,
            Some(408 | 429) => true,
            Some(code) => code >= 500,
        }
    }
}

impl From<String> for DeliveryFailure {
    fn from(message: String) -> Self {
        Self {
            status: None,
            message,
        }
    }
}

/// Claims and sends one queued activity.
///
/// Returns `true` when there was work, so the worker can keep draining the queue without
/// waiting for the next tick.
pub async fn deliver_once(state: &AppState) -> ApiResult<bool> {
    let pool = state.store().pool();
    let claimed = nodus_server_store::delivery::claim(pool, 1, CLAIM_LEASE_SECS).await?;
    let Some(row) = claimed.into_iter().next() else {
        return Ok(false);
    };
    match post(state, &row).await {
        Ok(status) => {
            nodus_server_store::delivery::delivered(pool, &row.id, Some(i32::from(status))).await?;
            tracing::info!(inbox = %row.inbox_url, status, "activity delivered");
        }
        Err(failure) => {
            let attempts = row.attempts + 1;
            let retry = failure.retryable();
            nodus_server_store::delivery::failed(
                pool,
                &row.id,
                attempts,
                failure.status.map(i32::from),
                &failure.message,
                retry,
            )
            .await?;
            tracing::warn!(
                inbox = %row.inbox_url,
                attempts,
                status = ?failure.status,
                retry,
                error = %failure.message,
                "activity delivery failed"
            );
        }
    }
    Ok(true)
}

/// Signs and posts an activity to the inbox it was queued for, returning the 2xx status.
async fn post(
    state: &AppState,
    row: &nodus_server_store::delivery::DeliveryRow,
) -> Result<u16, DeliveryFailure> {
    let url = reqwest::Url::parse(&row.inbox_url).map_err(|error| error.to_string())?;
    let Some(host) = url.host_str().map(std::borrow::ToOwned::to_owned) else {
        return Err(DeliveryFailure::network("the inbox has no host"));
    };
    let path = url.query().map_or_else(
        || url.path().to_owned(),
        |query| format!("{}?{query}", url.path()),
    );
    let client = crate::remote::outbound_client(&row.inbox_url, DELIVERY_TIMEOUT)
        .await
        .map_err(|error| DeliveryFailure::network(error.message().to_owned()))?;
    let body = serde_json::to_vec(&row.activity).map_err(|error| error.to_string())?;
    // An account whose actor document was never fetched has no key yet; mint it here so a
    // fresh account's first delivery can be signed instead of failing forever.
    let account = state
        .store()
        .account(&row.account_id)
        .await
        .map_err(|error| error.to_string())?
        .ok_or_else(|| "this account no longer exists".to_owned())?;
    crate::activitypub::ensure_identity(state, account)
        .await
        .map_err(|error| DeliveryFailure {
            // A deleted sender is not coming back: stop retrying instead of failing forever.
            status: Some(410),
            message: error.message().to_owned(),
        })?;
    let (uri, pem) =
        nodus_server_store::delivery::signing_key(state.store().pool(), &row.account_id)
            .await
            .map_err(|error| error.to_string())?
            .ok_or_else(|| "this account has no signing key".to_owned())?;
    let key_id = format!("{uri}#main-key");
    let signed =
        nodus_server_federation::sign("POST", &path, &host, Utc::now(), &body, &key_id, &pem)
            .map_err(|error| error.to_string())?;

    let mut request = client
        .post(url)
        .header(
            CONTENT_TYPE,
            HeaderValue::from_static("application/activity+json"),
        )
        .header(
            ACCEPT,
            HeaderValue::from_static("application/activity+json"),
        );
    for (name, value) in signed.pairs() {
        // The header names are ours, and the values are base64 or an HTTP date, so a bad
        // value would mean a bug in signing rather than anything a peer could send us.
        let header = HeaderValue::from_str(value).map_err(|error| error.to_string())?;
        request = request.header(name, header);
    }
    let response = request
        .body(body)
        .send()
        .await
        .map_err(|error| error.to_string())?;
    let status = response.status();
    if status.is_success() {
        return Ok(status.as_u16());
    }
    let detail: String = response
        .text()
        .await
        .unwrap_or_default()
        .chars()
        .take(200)
        .collect();
    Err(DeliveryFailure {
        status: Some(status.as_u16()),
        message: format!("inbox answered {status}: {detail}"),
    })
}

/// Drains the queue until there is nothing due, at most `BATCH` activities per round.
pub async fn drain(state: &AppState) -> usize {
    let mut sent = 0;
    for _ in 0..BATCH {
        match deliver_once(state).await {
            Ok(true) => sent += 1,
            Ok(false) => break,
            Err(error) => {
                tracing::warn!(error = %error.message(), "the delivery queue could not be read");
                break;
            }
        }
    }
    sent
}

/// The worker: looks for owed activities every `TICK`.
pub async fn run(state: AppState) {
    let mut ticker = tokio::time::interval(TICK);
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        ticker.tick().await;
        let sent = drain(&state).await;
        if sent > 0 {
            tracing::debug!(sent, "delivery round finished");
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{follow_answer, pointing, undoing, ActivityKind};

    #[test]
    fn a_withdrawal_names_the_activity_it_withdrew() {
        let actor = "https://social.test/users/ada";
        let object = "https://mastodon.test/users/eve";
        let follow = pointing(ActivityKind::Follow, "follows", actor, object);
        let undo = undoing(actor, follow.clone());
        assert_eq!(undo["type"], "Undo");
        assert_eq!(undo["object"]["id"], follow["id"]);
        assert_eq!(follow["id"], format!("{actor}#follows/{object}"));
    }

    #[test]
    fn two_relationships_get_their_own_ids() {
        let actor = "https://social.test/users/ada";
        let eve = pointing(
            ActivityKind::Follow,
            "follows",
            actor,
            "https://a.test/users/eve",
        );
        let bob = pointing(
            ActivityKind::Follow,
            "follows",
            actor,
            "https://b.test/users/bob",
        );
        assert_ne!(eve["id"], bob["id"]);
    }

    #[test]
    fn an_accept_answers_the_follow_it_received() {
        let value = follow_answer(
            ActivityKind::Accept,
            "https://social.test/users/ada",
            "https://mastodon.test/users/eve",
            Some("https://mastodon.test/users/eve#follows/7"),
        );
        assert_eq!(value["type"], "Accept");
        assert_eq!(value["actor"], "https://social.test/users/ada");
        assert_eq!(value["object"]["type"], "Follow");
        assert_eq!(
            value["object"]["id"],
            "https://mastodon.test/users/eve#follows/7"
        );
        assert_eq!(value["object"]["actor"], "https://mastodon.test/users/eve");
        assert_eq!(value["object"]["object"], "https://social.test/users/ada");
    }

    #[test]
    fn an_accept_without_an_id_still_names_the_follow() {
        let value = follow_answer(
            ActivityKind::Accept,
            "https://social.test/users/ada",
            "https://mastodon.test/users/eve",
            None,
        );
        assert_eq!(value["object"]["type"], "Follow");
        assert!(value["object"].get("id").is_none());
    }

    #[test]
    fn a_reject_says_so() {
        let value = follow_answer(
            ActivityKind::Reject,
            "https://social.test/users/ada",
            "https://mastodon.test/users/eve",
            None,
        );
        assert_eq!(value["type"], "Reject");
    }
}
