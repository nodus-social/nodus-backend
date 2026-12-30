//! On-demand, single-WebSocket live streaming for remote Misskey timelines.
//!
//! For each remote host, at most **one** outbound WebSocket (`wss://{host}/streaming`) is
//! opened regardless of how many signed-in viewers watch `local`, `hybrid`, or `global`.
//! Subscribing activates the shared socket and syncs incoming public notes into Postgres;
//! when the last viewer disconnects, a short grace window runs and the socket closes
//! cleanly.

use std::collections::{HashMap, HashSet};
use std::convert::Infallible;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, LazyLock, Mutex};
use std::time::{Duration, Instant};

use axum::body::{Body, Bytes};
use axum::extract::{Query, State};
use axum::http::header::{AUTHORIZATION, CACHE_CONTROL, CONNECTION, CONTENT_TYPE};
use axum::http::{HeaderMap, HeaderValue, StatusCode};
use axum::response::Response;
use axum::Json;
use futures_util::{stream, SinkExt, StreamExt};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use tokio::net::TcpStream;
use tokio::sync::{broadcast, watch, Notify};
use tokio::time;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::Message;

use nodus_server_store::accounts::{self, RemoteAccount, RemoteBackfill};
use nodus_server_store::live;
use nodus_server_store::statuses;

use crate::auth::{authenticate, Auth, Peer};
use crate::backfill::Budget;
use crate::dto::StatusDto;
use crate::error::{ApiError, ApiResult};
use crate::state::AppState;

const USER_AGENT: &str = concat!("nodus/", env!("CARGO_PKG_VERSION"));
const DEFAULT_MAX_HOSTS: usize = 32;
const DEFAULT_IDLE_GRACE_SECS: u64 = 20;
const SEED_MIN_INTERVAL: Duration = Duration::from_secs(15);
const BROADCAST_CAPACITY: usize = 256;
const NOTE_INGEST_BUDGET: Duration = Duration::from_secs(3);
const PING_INTERVAL: Duration = Duration::from_secs(30);
const KEEPALIVE_INTERVAL: Duration = Duration::from_secs(15);
const BACKOFF_STEPS_SECS: [u64; 6] = [2, 4, 8, 16, 32, 60];
const DEFAULT_PAGE_LIMIT: u32 = 20;
const MAX_PAGE_LIMIT: u32 = 40;

/// One public Misskey streaming timeline channel.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub(crate) enum MisskeyChannel {
    Local,
    Hybrid,
    Global,
}

impl MisskeyChannel {
    pub(crate) fn parse(raw: Option<&str>) -> ApiResult<Self> {
        match raw.unwrap_or("local").trim().to_ascii_lowercase().as_str() {
            "" | "local" | "localtimeline" => Ok(Self::Local),
            "hybrid" | "social" | "hybridtimeline" => Ok(Self::Hybrid),
            "global" | "globaltimeline" => Ok(Self::Global),
            other => Err(ApiError::unprocessable(format!(
                "Unknown remote timeline channel: {other}"
            ))),
        }
    }

    pub(crate) fn slug(self) -> &'static str {
        match self {
            Self::Local => "local",
            Self::Hybrid => "hybrid",
            Self::Global => "global",
        }
    }

    pub(crate) fn ws_channel(self) -> &'static str {
        match self {
            Self::Local => "localTimeline",
            Self::Hybrid => "hybridTimeline",
            Self::Global => "globalTimeline",
        }
    }

    pub(crate) fn rest_path(self) -> &'static str {
        match self {
            Self::Local => "/api/notes/local-timeline",
            Self::Hybrid => "/api/notes/hybrid-timeline",
            Self::Global => "/api/notes/global-timeline",
        }
    }

    fn from_ws_id(id: &str) -> Option<Self> {
        match id {
            "localTimeline" => Some(Self::Local),
            "hybridTimeline" => Some(Self::Hybrid),
            "globalTimeline" => Some(Self::Global),
            _ => None,
        }
    }
}

#[derive(Clone, Debug)]
pub(crate) enum StreamEvent {
    Update(String),
    Delete(String),
}

struct ChannelSlot {
    subscribers: usize,
    tx: broadcast::Sender<StreamEvent>,
}

struct HostStream {
    channels: Mutex<HashMap<MisskeyChannel, ChannelSlot>>,
    control_wake: Notify,
    running: AtomicBool,
}

impl HostStream {
    fn new() -> Self {
        Self {
            channels: Mutex::new(HashMap::new()),
            control_wake: Notify::new(),
            running: AtomicBool::new(false),
        }
    }

    fn total_subscribers(&self) -> usize {
        self.channels
            .lock()
            .map_or(0, |guard| guard.values().map(|slot| slot.subscribers).sum())
    }

    fn active_channels(&self) -> HashSet<MisskeyChannel> {
        self.channels
            .lock()
            .map(|guard| {
                guard
                    .iter()
                    .filter(|(_, slot)| slot.subscribers > 0)
                    .map(|(ch, _)| *ch)
                    .collect()
            })
            .unwrap_or_default()
    }

    fn channel_subscribers(&self, channel: MisskeyChannel) -> usize {
        self.channels
            .lock()
            .ok()
            .and_then(|guard| guard.get(&channel).map(|slot| slot.subscribers))
            .unwrap_or(0)
    }

    fn send_event(&self, channel: MisskeyChannel, event: StreamEvent) {
        if let Ok(guard) = self.channels.lock() {
            if let Some(slot) = guard.get(&channel) {
                if slot.subscribers > 0 {
                    let _ = slot.tx.send(event);
                }
            }
        }
    }

    fn send_status_id(&self, channel: MisskeyChannel, status_id: String) {
        self.send_event(channel, StreamEvent::Update(status_id));
    }

    fn broadcast_delete(&self, status_id: &str) {
        if let Ok(guard) = self.channels.lock() {
            for slot in guard.values() {
                if slot.subscribers > 0 {
                    let _ = slot.tx.send(StreamEvent::Delete(status_id.to_owned()));
                }
            }
        }
    }
}

static REMOTE_STREAMS: LazyLock<Mutex<HashMap<String, Arc<HostStream>>>> =
    LazyLock::new(|| Mutex::new(HashMap::new()));

static SEED_CACHE: LazyLock<Mutex<HashMap<(String, MisskeyChannel), Instant>>> =
    LazyLock::new(|| Mutex::new(HashMap::new()));

fn max_hosts() -> usize {
    std::env::var("NODUS_REMOTE_STREAM_MAX_HOSTS")
        .ok()
        .and_then(|v| v.trim().parse::<usize>().ok())
        .filter(|v| *v > 0)
        .unwrap_or(DEFAULT_MAX_HOSTS)
}

fn idle_grace() -> Duration {
    let secs = std::env::var("NODUS_REMOTE_STREAM_IDLE_GRACE_SECS")
        .ok()
        .and_then(|v| v.trim().parse::<u64>().ok())
        .unwrap_or(DEFAULT_IDLE_GRACE_SECS);
    Duration::from_secs(secs)
}

pub(crate) struct StreamSubscription {
    host: String,
    channel: MisskeyChannel,
    hub: Arc<HostStream>,
    rx: broadcast::Receiver<StreamEvent>,
}

impl StreamSubscription {
    pub(crate) async fn recv(&mut self) -> Result<StreamEvent, broadcast::error::RecvError> {
        self.rx.recv().await
    }
}

impl Drop for StreamSubscription {
    fn drop(&mut self) {
        if let Ok(mut guard) = self.hub.channels.lock() {
            if let Some(slot) = guard.get_mut(&self.channel) {
                slot.subscribers = slot.subscribers.saturating_sub(1);
            }
        }
        self.hub.control_wake.notify_one();
    }
}

pub(crate) async fn ensure_host_allowed(state: &AppState, host: &str) -> ApiResult<()> {
    let pool = state.store().pool();
    if nodus_server_store::pauses::in_force(pool, host)
        .await
        .unwrap_or(false)
    {
        return Err(ApiError::new(
            StatusCode::FORBIDDEN,
            "That remote instance is currently paused.",
        ));
    }
    let suspended: bool = sqlx::query_scalar(
        "SELECT EXISTS(SELECT 1 FROM instance_block WHERE domain = $1 AND severity = 'suspend')",
    )
    .bind(host)
    .fetch_one(pool)
    .await
    .unwrap_or(false);
    if suspended {
        return Err(ApiError::new(
            StatusCode::FORBIDDEN,
            "That remote instance is suspended.",
        ));
    }
    Ok(())
}

pub(crate) fn subscribe(
    state: &AppState,
    host: &str,
    channel: MisskeyChannel,
) -> ApiResult<StreamSubscription> {
    let (hub, should_spawn) = {
        let mut map = REMOTE_STREAMS
            .lock()
            .map_err(|_| ApiError::new(StatusCode::INTERNAL_SERVER_ERROR, "stream hub poisoned"))?;
        let hub = if let Some(existing) = map.get(host) {
            Arc::clone(existing)
        } else {
            if map.len() >= max_hosts() {
                return Err(ApiError::new(
                    StatusCode::TOO_MANY_REQUESTS,
                    "Too many active remote live streams.",
                ));
            }
            let created = Arc::new(HostStream::new());
            map.insert(host.to_owned(), Arc::clone(&created));
            created
        };
        let should_spawn = !hub.running.swap(true, Ordering::AcqRel);
        (hub, should_spawn)
    };

    let rx = {
        let mut channels = hub
            .channels
            .lock()
            .map_err(|_| ApiError::new(StatusCode::INTERNAL_SERVER_ERROR, "stream hub poisoned"))?;
        let slot = channels.entry(channel).or_insert_with(|| {
            let (tx, _) = broadcast::channel(BROADCAST_CAPACITY);
            ChannelSlot { subscribers: 0, tx }
        });
        slot.subscribers += 1;
        slot.tx.subscribe()
    };

    hub.control_wake.notify_one();

    if should_spawn {
        let task_state = state.clone();
        let task_host = host.to_owned();
        let task_hub = Arc::clone(&hub);
        tokio::spawn(async move {
            run_host_stream(task_state, task_host, task_hub).await;
        });
    }

    Ok(StreamSubscription {
        host: host.to_owned(),
        channel,
        hub,
        rx,
    })
}

fn host_stream_stats(host: &str, channel: MisskeyChannel) -> (bool, usize) {
    let Ok(map) = REMOTE_STREAMS.lock() else {
        return (false, 0);
    };
    let Some(hub) = map.get(host) else {
        return (false, 0);
    };
    let subs = hub.channel_subscribers(channel);
    (hub.running.load(Ordering::Acquire) && subs > 0, subs)
}

fn remove_host_if_idle(host: &str, hub: &Arc<HostStream>) -> bool {
    let Ok(mut map) = REMOTE_STREAMS.lock() else {
        return true;
    };
    if hub.total_subscribers() > 0 {
        return false;
    }
    if let Some(current) = map.get(host) {
        if Arc::ptr_eq(current, hub) {
            map.remove(host);
        }
    }
    hub.running.store(false, Ordering::Release);
    true
}

fn build_connect_frame(channel: MisskeyChannel) -> String {
    let name = channel.ws_channel();
    json!({
        "type": "connect",
        "body": {
            "channel": name,
            "id": name,
        }
    })
    .to_string()
}

fn build_disconnect_frame(channel: MisskeyChannel) -> String {
    json!({
        "type": "disconnect",
        "body": {
            "id": channel.ws_channel(),
        }
    })
    .to_string()
}

/// Parses an inbound Misskey streaming text message into `(channel, note_json)` when it
/// carries a timeline note event.
fn parse_note_frame(raw: &str) -> Option<(MisskeyChannel, Value)> {
    let value: Value = serde_json::from_str(raw).ok()?;
    if value.get("type").and_then(Value::as_str) != Some("channel") {
        return None;
    }
    let body = value.get("body")?;
    let id = body.get("id").and_then(Value::as_str)?;
    let channel = MisskeyChannel::from_ws_id(id)?;
    if body.get("type").and_then(Value::as_str) != Some("note") {
        return None;
    }
    let note = body.get("body")?.clone();
    note.is_object().then_some((channel, note))
}

/// Parses an inbound Misskey note deletion event (`noteUpdated/deleted` or
/// `channel/noteDeleted`) into the remote note id.
fn parse_delete_frame(raw: &str) -> Option<String> {
    let value: Value = serde_json::from_str(raw).ok()?;
    let body = value.get("body")?;
    match value.get("type").and_then(Value::as_str)? {
        "noteUpdated" => {
            if body.get("type").and_then(Value::as_str) != Some("deleted") {
                return None;
            }
            non_empty_str(body, "id").map(str::to_owned)
        }
        "channel" => {
            if body.get("type").and_then(Value::as_str) != Some("noteDeleted") {
                return None;
            }
            let inner = body.get("body")?;
            non_empty_str(inner, "noteId")
                .or_else(|| non_empty_str(inner, "id"))
                .map(str::to_owned)
        }
        _ => None,
    }
}

async fn wait_shutdown(rx: &mut Option<watch::Receiver<bool>>) {
    match rx {
        Some(rx) => {
            let _ = rx.changed().await;
        }
        None => std::future::pending::<()>().await,
    }
}

async fn wait_idle_grace(hub: &HostStream, shutdown: &mut Option<watch::Receiver<bool>>) -> bool {
    let deadline = time::Instant::now() + idle_grace();
    loop {
        if hub.total_subscribers() > 0 {
            return true;
        }
        tokio::select! {
            () = wait_shutdown(shutdown) => return false,
            () = hub.control_wake.notified() => {
                if hub.total_subscribers() > 0 {
                    return true;
                }
            }
            () = time::sleep_until(deadline) => {
                return hub.total_subscribers() > 0;
            }
        }
    }
}

#[allow(clippy::too_many_lines)]
async fn run_host_stream(state: AppState, host: String, hub: Arc<HostStream>) {
    let origin = format!("https://{host}");
    let mut shutdown = live::shutdown();
    let mut attempt = 0usize;

    loop {
        if shutdown.as_ref().is_some_and(|rx| *rx.borrow()) {
            break;
        }
        if hub.total_subscribers() == 0 && !wait_idle_grace(&hub, &mut shutdown).await {
            break;
        }

        let ws_url = format!("wss://{host}/streaming");
        let addr = match crate::remote::resolve_public_addr(&host, 443).await {
            Ok(addr) => addr,
            Err(error) => {
                tracing::debug!(%host, message = error.message(), "remote stream DNS refused");
                if !backoff_wait(&hub, &mut shutdown, &mut attempt).await {
                    break;
                }
                continue;
            }
        };

        let Ok(Ok(tcp)) = time::timeout(Duration::from_secs(10), TcpStream::connect(addr)).await
        else {
            tracing::debug!(%host, %addr, "remote stream TCP connect failed");
            if !backoff_wait(&hub, &mut shutdown, &mut attempt).await {
                break;
            }
            continue;
        };

        let Ok(mut req) = ws_url.into_client_request() else {
            break;
        };
        if let Ok(ua) = HeaderValue::from_str(USER_AGENT) {
            req.headers_mut().insert(axum::http::header::USER_AGENT, ua);
        }

        let ws = match time::timeout(
            Duration::from_secs(10),
            tokio_tungstenite::client_async_tls_with_config(req, tcp, None, None),
        )
        .await
        {
            Ok(Ok((socket, _))) => socket,
            Ok(Err(error)) => {
                tracing::debug!(%host, %error, "remote stream WS handshake failed");
                if !backoff_wait(&hub, &mut shutdown, &mut attempt).await {
                    break;
                }
                continue;
            }
            Err(_) => {
                tracing::debug!(%host, "remote stream WS handshake timed out");
                if !backoff_wait(&hub, &mut shutdown, &mut attempt).await {
                    break;
                }
                continue;
            }
        };

        attempt = 0;
        tracing::info!(%host, "connected shared Misskey live timeline stream");
        let (mut write, mut read) = ws.split();
        let mut connected: HashSet<MisskeyChannel> = HashSet::new();
        if sync_channels(&hub, &mut connected, &mut write)
            .await
            .is_err()
        {
            continue;
        }
        let mut ping = time::interval_at(time::Instant::now() + PING_INTERVAL, PING_INTERVAL);
        let mut closed_idle = false;

        loop {
            if shutdown.as_ref().is_some_and(|rx| *rx.borrow()) {
                let _ = write.send(Message::Close(None)).await;
                remove_host_if_idle(&host, &hub);
                return;
            }
            tokio::select! {
                () = wait_shutdown(&mut shutdown) => {
                    let _ = write.send(Message::Close(None)).await;
                    remove_host_if_idle(&host, &hub);
                    return;
                }
                () = hub.control_wake.notified() => {
                    if sync_channels(&hub, &mut connected, &mut write).await.is_err() {
                        break;
                    }
                    if hub.total_subscribers() == 0 {
                        if !wait_idle_grace(&hub, &mut shutdown).await {
                            let _ = write.send(Message::Close(None)).await;
                            closed_idle = true;
                            break;
                        }
                        if sync_channels(&hub, &mut connected, &mut write).await.is_err() {
                            break;
                        }
                    }
                }
                _ = ping.tick() => {
                    if write.send(Message::Ping(Bytes::new())).await.is_err() {
                        break;
                    }
                }
                frame = read.next() => match frame {
                    Some(Ok(Message::Text(text))) => {
                        if let Some((channel, note)) = parse_note_frame(&text) {
                            if let Some(status_id) =
                                ingest_stream_note(&state, &host, &origin, &note).await
                            {
                                hub.send_status_id(channel, status_id);
                            }
                        } else if let Some(note_id) = parse_delete_frame(&text) {
                            if let Some(deleted_id) =
                                delete_stream_note(&state, &origin, &note_id).await
                            {
                                hub.broadcast_delete(&deleted_id);
                            }
                        }
                    }
                    Some(Ok(Message::Ping(payload))) => {
                        let _ = write.send(Message::Pong(payload)).await;
                    }
                    Some(Ok(Message::Close(_))) | None => break,
                    Some(Err(error)) => {
                        tracing::debug!(%host, %error, "remote stream WS read error");
                        break;
                    }
                    Some(Ok(_)) => {}
                }
            }
        }

        if closed_idle && remove_host_if_idle(&host, &hub) {
            tracing::info!(%host, "closed idle shared Misskey live timeline stream");
            return;
        }
        if hub.total_subscribers() == 0 && !wait_idle_grace(&hub, &mut shutdown).await {
            break;
        }
        if hub.total_subscribers() > 0 && backoff_wait(&hub, &mut shutdown, &mut attempt).await {
            continue;
        }
        if !remove_host_if_idle(&host, &hub) {
            continue;
        }
        break;
    }
}

async fn sync_channels<S>(
    hub: &HostStream,
    connected: &mut HashSet<MisskeyChannel>,
    write: &mut S,
) -> Result<(), ()>
where
    S: futures_util::Sink<Message> + Unpin,
{
    let desired = hub.active_channels();
    let to_add: Vec<MisskeyChannel> = desired.difference(connected).copied().collect();
    let to_remove: Vec<MisskeyChannel> = connected.difference(&desired).copied().collect();

    for ch in to_add {
        write
            .send(Message::Text(build_connect_frame(ch).into()))
            .await
            .map_err(|_| ())?;
        connected.insert(ch);
    }
    for ch in to_remove {
        write
            .send(Message::Text(build_disconnect_frame(ch).into()))
            .await
            .map_err(|_| ())?;
        connected.remove(&ch);
    }
    Ok(())
}

async fn backoff_wait(
    hub: &HostStream,
    shutdown: &mut Option<watch::Receiver<bool>>,
    attempt: &mut usize,
) -> bool {
    let idx = (*attempt).min(BACKOFF_STEPS_SECS.len() - 1);
    let delay = Duration::from_secs(BACKOFF_STEPS_SECS[idx]);
    *attempt = attempt.saturating_add(1);
    let deadline = time::Instant::now() + delay;
    loop {
        if hub.total_subscribers() == 0 {
            return wait_idle_grace(hub, shutdown).await;
        }
        tokio::select! {
            () = wait_shutdown(shutdown) => return false,
            () = hub.control_wake.notified() => {
                if hub.total_subscribers() == 0 {
                    return wait_idle_grace(hub, shutdown).await;
                }
            }
            () = time::sleep_until(deadline) => {
                return hub.total_subscribers() > 0;
            }
        }
    }
}

fn non_empty_str<'a>(value: &'a Value, key: &str) -> Option<&'a str> {
    value
        .get(key)
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
}

fn user_collection_visibility(user: &Value, key: &str) -> Option<&'static str> {
    let raw = user
        .get(key)
        .or_else(|| user.get("ffVisibility"))
        .and_then(Value::as_str)?
        .trim();
    if raw.eq_ignore_ascii_case("public") {
        Some("public")
    } else if raw.eq_ignore_ascii_case("followers") {
        Some("followers")
    } else if raw.eq_ignore_ascii_case("private") || raw.eq_ignore_ascii_case("specified") {
        Some("private")
    } else {
        None
    }
}

async fn upsert_note_author(
    state: &AppState,
    origin: &str,
    origin_host: &str,
    note: &Value,
) -> Option<accounts::AccountRow> {
    let user = note.get("user")?.as_object()?;
    let user_val = Value::Object(user.clone());
    let username = non_empty_str(&user_val, "username")?;
    let host = non_empty_str(&user_val, "host")
        .map_or_else(|| origin_host.to_owned(), str::to_ascii_lowercase);
    let pool = state.store().pool();

    if host.eq_ignore_ascii_case(&state.instance().domain) {
        return accounts::by_handle(pool, username, None)
            .await
            .ok()
            .flatten();
    }

    let uri = non_empty_str(&user_val, "uri")
        .map(str::to_owned)
        .or_else(|| non_empty_str(&user_val, "id").map(|uid| format!("{origin}/users/{uid}")))?;
    let display_name = crate::html::escape_text(
        user_val
            .get("name")
            .and_then(Value::as_str)
            .unwrap_or_default(),
    );
    let avatar_url = non_empty_str(&user_val, "avatarUrl").and_then(crate::emoji::sanitize_url);
    let header_url = non_empty_str(&user_val, "bannerUrl").and_then(crate::emoji::sanitize_url);
    let locked = user_val
        .get("isLocked")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    let bot = user_val
        .get("isBot")
        .and_then(Value::as_bool)
        .unwrap_or(false);

    let remote = RemoteAccount {
        uri: &uri,
        username,
        domain: &host,
        display_name: &display_name,
        note: "",
        avatar_url: avatar_url.as_deref(),
        header_url: header_url.as_deref(),
        inbox_url: None,
        shared_inbox_url: None,
        public_key_pem: None,
        locked,
        bot,
    };
    let row = accounts::upsert_remote(pool, &remote).await.ok()?;

    let mut roles = crate::roles::from_misskey_show(&user_val);
    if let Some(list) = roles.as_mut() {
        crate::roles::apply_cached_icon_blurhashes(list);
    }
    let stored_roles = roles.as_ref().map(|list| crate::roles::stored(list));
    let decorations = crate::roles::from_misskey_show_decorations(&user_val);
    let stored_decos = decorations
        .as_ref()
        .map(|list| crate::roles::stored_decorations(list));
    let emojis = crate::emoji::from_misskey_map(user_val.get("emojis"));
    let stored_emojis = (!emojis.is_empty()).then(|| crate::emoji::stored(&emojis));
    let created_at = non_empty_str(&user_val, "createdAt")
        .and_then(|raw| chrono::DateTime::parse_from_rfc3339(raw).ok())
        .map(|dt| dt.with_timezone(&chrono::Utc));

    let found = RemoteBackfill {
        emojis: stored_emojis.as_ref(),
        roles: stored_roles.as_ref(),
        avatar_decorations: stored_decos.as_ref(),
        avatar_blurhash: non_empty_str(&user_val, "avatarBlurhash"),
        banner_blurhash: non_empty_str(&user_val, "bannerBlurhash"),
        created_at,
        is_cat: user_val.get("isCat").and_then(Value::as_bool),
        online_status: non_empty_str(&user_val, "onlineStatus"),
        followers_visibility: user_collection_visibility(&user_val, "followersVisibility"),
        following_visibility: user_collection_visibility(&user_val, "followingVisibility"),
        ..RemoteBackfill::default()
    };
    let saved = accounts::save_remote_backfill(pool, &row.id, &found)
        .await
        .ok()
        .flatten()
        .unwrap_or(row);
    crate::federated_media::spawn_account_asset_federation(state.clone(), saved.clone());
    Some(saved)
}

/// Syncs one Misskey note into Postgres without extra remote fetches beyond cached emoji
/// lookups. Returns the local status id when stored (or already present).
async fn ingest_stream_note(
    state: &AppState,
    host: &str,
    origin: &str,
    note: &Value,
) -> Option<String> {
    if note.get("localOnly").and_then(Value::as_bool) == Some(true) {
        return None;
    }
    let visibility = note
        .get("visibility")
        .and_then(Value::as_str)
        .unwrap_or("public");
    if visibility != "public" && visibility != "home" {
        return None;
    }
    let note_uri = crate::backfill::misskey_note_uri(note, origin)?;
    let pool = state.store().pool();
    if let Ok(Some(existing)) = statuses::by_uri(pool, &note_uri).await {
        return Some(existing.id);
    }
    let author = upsert_note_author(state, origin, host, note).await?;
    let parent_uri = crate::backfill::misskey_reply_parent_uri(note, origin);
    let mut document = crate::backfill::misskey_note_document(note, origin, parent_uri.as_deref())?;
    let budget = Budget::start(NOTE_INGEST_BUDGET);
    crate::backfill::resolve_missing_local_emojis(
        state,
        origin,
        host,
        &mut document,
        None,
        &budget,
    )
    .await;
    let id =
        crate::backfill::published_id(&note_uri, document.get("published").and_then(Value::as_str));
    if crate::activitypub::ingest_note_with_id(
        state,
        &author,
        &document,
        Some(&id),
        crate::quote::QuoteFetch::LocalOnly,
    )
    .await
    .is_err()
    {
        return None;
    }
    statuses::by_uri(pool, &note_uri)
        .await
        .ok()
        .flatten()
        .map(|row| row.id)
}

async fn delete_stream_note(state: &AppState, origin: &str, note_id: &str) -> Option<String> {
    let note_uri = crate::backfill::misskey_note_uri_for_id(note_id, origin)?;
    let pool = state.store().pool();
    let row = statuses::by_uri(pool, &note_uri).await.ok().flatten()?;
    if row.local {
        return None;
    }
    match statuses::delete_remote(pool, &note_uri, &row.account_id).await {
        Ok(true) => {
            crate::federated_media::clear_status_media_references(state, &row.id).await;
            live::status_deleted(&row.account_id, &row.id, &[]);
            Some(row.id)
        }
        _ => None,
    }
}

fn seed_allowed(host: &str, channel: MisskeyChannel) -> bool {
    let Ok(mut cache) = SEED_CACHE.lock() else {
        return true;
    };
    let key = (host.to_owned(), channel);
    if let Some(last) = cache.get(&key) {
        if last.elapsed() < SEED_MIN_INTERVAL {
            return false;
        }
    }
    if cache.len() > 256 {
        cache.retain(|_, at| at.elapsed() < SEED_MIN_INTERVAL * 4);
    }
    cache.insert(key, Instant::now());
    true
}

#[derive(Debug, Deserialize)]
pub(crate) struct RemoteTimelineQuery {
    host: String,
    channel: Option<String>,
    limit: Option<u32>,
    until_id: Option<String>,
}

#[derive(Debug, Serialize)]
pub(crate) struct RemoteTimelineResponse {
    host: String,
    channel: &'static str,
    active: bool,
    subscribers: usize,
    next_until_id: Option<String>,
    items: Vec<StatusDto>,
}

/// `GET /api/v1/nodus/remote-timeline?host=...&channel=local&limit=20&until_id=...`
pub(crate) async fn get_remote_timeline(
    State(state): State<AppState>,
    auth: Auth,
    Query(query): Query<RemoteTimelineQuery>,
) -> ApiResult<Json<RemoteTimelineResponse>> {
    auth.require_scope("read:statuses")?;
    let host = crate::remote::validate_remote_stream_host(&query.host, &state.instance().domain)?;
    let channel = MisskeyChannel::parse(query.channel.as_deref())?;
    ensure_host_allowed(&state, &host).await?;

    let limit = query
        .limit
        .unwrap_or(DEFAULT_PAGE_LIMIT)
        .clamp(1, MAX_PAGE_LIMIT);
    let until_id = query
        .until_id
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty());
    let origin = format!("https://{host}");
    let mut synced_ids: Vec<String> = Vec::new();
    let mut next_until_id: Option<String> = None;

    if until_id.is_some() || seed_allowed(&host, channel) {
        let url_str = format!("{origin}{}", channel.rest_path());
        if let Ok(url) = url::Url::parse(&url_str) {
            if let Ok(client) = crate::remote::client_for(&url).await {
                let mut body = json!({ "limit": limit });
                if let Some(until) = until_id {
                    body["untilId"] = json!(until);
                }
                if let Ok(resp) = client
                    .post(url.as_str())
                    .header(reqwest::header::ACCEPT, "application/json")
                    .header(reqwest::header::CONTENT_TYPE, "application/json")
                    .json(&body)
                    .send()
                    .await
                {
                    if resp.status().is_success() {
                        if let Ok(notes) = resp.json::<Vec<Value>>().await {
                            next_until_id = notes
                                .last()
                                .and_then(|n| n.get("id").and_then(Value::as_str))
                                .map(str::to_owned);
                            for note in &notes {
                                if let Some(id) =
                                    ingest_stream_note(&state, &host, &origin, note).await
                                {
                                    if !synced_ids.contains(&id) {
                                        synced_ids.push(id);
                                    }
                                }
                            }
                        }
                    }
                }
            }
        }
    }

    let pool = state.store().pool();
    let mut rows = Vec::new();
    if synced_ids.is_empty() && until_id.is_none() {
        rows = statuses::recent_by_domain(pool, &host, i64::from(limit))
            .await
            .unwrap_or_default();
    } else {
        for id in &synced_ids {
            if let Ok(Some(row)) = statuses::by_id(pool, id).await {
                rows.push(row);
            }
        }
        rows.sort_by(|a, b| {
            b.created_at
                .cmp(&a.created_at)
                .then_with(|| b.id.cmp(&a.id))
        });
    }

    let viewer = auth.0.account.id.as_str();
    let (items, _, _) =
        crate::pages::hydrate_statuses(&state, rows, Some(viewer), &[], None).await?;
    let (active, subscribers) = host_stream_stats(&host, channel);
    Ok(Json(RemoteTimelineResponse {
        host,
        channel: channel.slug(),
        active,
        subscribers,
        next_until_id,
        items,
    }))
}

#[derive(Debug, Deserialize)]
pub(crate) struct RemoteStreamQuery {
    host: String,
    channel: Option<String>,
    access_token: Option<String>,
}

fn header_token(headers: &HeaderMap) -> Option<&str> {
    let raw = headers.get(AUTHORIZATION)?.to_str().ok()?;
    let token = raw
        .strip_prefix("Bearer ")
        .or_else(|| raw.strip_prefix("bearer "))?;
    (!token.is_empty()).then_some(token)
}

struct RemoteSseState {
    state: AppState,
    viewer_id: String,
    sub: StreamSubscription,
    shutdown: Option<watch::Receiver<bool>>,
    ticker: time::Interval,
}

async fn next_sse_frame(
    mut ctx: RemoteSseState,
) -> Option<(Result<Bytes, Infallible>, RemoteSseState)> {
    loop {
        if ctx.shutdown.as_ref().is_some_and(|rx| *rx.borrow()) {
            return None;
        }
        tokio::select! {
            biased;
            () = wait_shutdown(&mut ctx.shutdown) => return None,
            recv = ctx.sub.rx.recv() => match recv {
                Ok(StreamEvent::Update(status_id)) => {
                    if let Ok(Some(row)) = statuses::by_id(ctx.state.store().pool(), &status_id).await {
                        if let Ok((mut items, _, _)) = crate::pages::hydrate_statuses(
                            &ctx.state,
                            vec![row],
                            Some(&ctx.viewer_id),
                            &[],
                            None,
                        ).await {
                            if let Some(dto) = items.pop() {
                                if let Ok(data) = serde_json::to_string(&dto) {
                                    let frame = format!("event: update\ndata: {data}\n\n");
                                    return Some((Ok(Bytes::from(frame)), ctx));
                                }
                            }
                        }
                    }
                }
                Ok(StreamEvent::Delete(status_id)) => {
                    let frame = format!("event: delete\ndata: {status_id}\n\n");
                    return Some((Ok(Bytes::from(frame)), ctx));
                }
                Err(broadcast::error::RecvError::Lagged(_)) => {}
                Err(broadcast::error::RecvError::Closed) => return None,
            },
            _ = ctx.ticker.tick() => {
                return Some((Ok(Bytes::from_static(b": keepalive\n\n")), ctx));
            }
        }
    }
}

/// `GET /api/v1/nodus/remote-timeline/stream?host=...&channel=local&access_token=...`
pub(crate) async fn stream_remote_timeline(
    State(state): State<AppState>,
    Query(query): Query<RemoteStreamQuery>,
    headers: HeaderMap,
    peer: Peer,
) -> ApiResult<Response> {
    let token = query
        .access_token
        .as_deref()
        .or_else(|| header_token(&headers))
        .ok_or_else(|| ApiError::unauthorized("The access token is invalid"))?;
    let auth = Auth(authenticate(&state, token, peer).await?);
    auth.require_scope("read:statuses")?;

    let host = crate::remote::validate_remote_stream_host(&query.host, &state.instance().domain)?;
    let channel = MisskeyChannel::parse(query.channel.as_deref())?;
    ensure_host_allowed(&state, &host).await?;

    let sub = subscribe(&state, &host, channel)?;
    let subscribers = sub.hub.channel_subscribers(sub.channel);
    let status_json = json!({
        "active": true,
        "host": sub.host,
        "channel": sub.channel.slug(),
        "subscribers": subscribers,
    })
    .to_string();
    let opening = stream::iter(vec![
        Ok::<Bytes, Infallible>(Bytes::from_static(b": nodus remote stream\n\n")),
        Ok::<Bytes, Infallible>(Bytes::from(format!(
            "event: status\ndata: {status_json}\n\n"
        ))),
    ]);
    let ctx = RemoteSseState {
        state,
        viewer_id: auth.0.account.id,
        sub,
        shutdown: live::shutdown(),
        ticker: time::interval_at(
            time::Instant::now() + KEEPALIVE_INTERVAL,
            KEEPALIVE_INTERVAL,
        ),
    };
    let body = Body::from_stream(opening.chain(stream::unfold(ctx, next_sse_frame)));
    let mut response = Response::new(body);
    let resp_headers = response.headers_mut();
    resp_headers.insert(CONTENT_TYPE, HeaderValue::from_static("text/event-stream"));
    resp_headers.insert(CACHE_CONTROL, HeaderValue::from_static("no-cache"));
    resp_headers.insert(CONNECTION, HeaderValue::from_static("keep-alive"));
    resp_headers.insert("x-accel-buffering", HeaderValue::from_static("no"));
    Ok(response)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::remote::validate_remote_stream_host;

    #[test]
    fn host_validation_accepts_remote_domains_and_refuses_unsafe_targets() {
        assert_eq!(
            validate_remote_stream_host("misskey.io", "nodus.test").expect("valid host"),
            "misskey.io"
        );
        assert_eq!(
            validate_remote_stream_host("https://Misskey.IO/", "nodus.test").expect("normalized"),
            "misskey.io"
        );
        for bad in [
            "",
            "localhost",
            "sub.localhost",
            "service.local",
            "127.0.0.1",
            "10.0.0.1",
            "::1",
            "nodus.test",
            "misskey.io:443",
            "misskey.io/path",
            "user@misskey.io",
            "no-dot",
            "-bad.example",
        ] {
            assert!(
                validate_remote_stream_host(bad, "nodus.test").is_err(),
                "expected refusal for {bad}"
            );
        }
    }

    #[test]
    fn channel_parsing_and_ws_frames_match_misskey_protocol() {
        assert_eq!(
            MisskeyChannel::parse(None).expect("default"),
            MisskeyChannel::Local
        );
        assert_eq!(
            MisskeyChannel::parse(Some("hybrid")).expect("hybrid"),
            MisskeyChannel::Hybrid
        );
        assert_eq!(
            MisskeyChannel::parse(Some("globalTimeline")).expect("global"),
            MisskeyChannel::Global
        );
        assert!(MisskeyChannel::parse(Some("dm")).is_err());

        let connect: Value = serde_json::from_str(&build_connect_frame(MisskeyChannel::Local))
            .expect("connect json");
        assert_eq!(connect["type"], "connect");
        assert_eq!(connect["body"]["channel"], "localTimeline");
        assert_eq!(connect["body"]["id"], "localTimeline");

        let disconnect: Value =
            serde_json::from_str(&build_disconnect_frame(MisskeyChannel::Global))
                .expect("disconnect json");
        assert_eq!(disconnect["type"], "disconnect");
        assert_eq!(disconnect["body"]["id"], "globalTimeline");

        let frame = json!({
            "type": "channel",
            "body": {
                "id": "hybridTimeline",
                "type": "note",
                "body": {
                    "id": "abc123",
                    "text": "hello"
                }
            }
        })
        .to_string();
        let (ch, note) = parse_note_frame(&frame).expect("note frame");
        assert_eq!(ch, MisskeyChannel::Hybrid);
        assert_eq!(note["id"], "abc123");

        let other = json!({
            "type": "channel",
            "body": {
                "id": "hybridTimeline",
                "type": "noteDeleted",
                "body": { "noteId": "abc123" }
            }
        })
        .to_string();
        assert!(parse_note_frame(&other).is_none());
        assert_eq!(parse_delete_frame(&other).as_deref(), Some("abc123"));

        let note_updated = json!({
            "type": "noteUpdated",
            "body": {
                "id": "xyz789",
                "type": "deleted",
                "body": { "deletedAt": "2026-12-29T20:00:00Z" }
            }
        })
        .to_string();
        assert_eq!(parse_delete_frame(&note_updated).as_deref(), Some("xyz789"));

        let reacted = json!({
            "type": "noteUpdated",
            "body": {
                "id": "xyz789",
                "type": "reacted",
                "body": { "reaction": "👍" }
            }
        })
        .to_string();
        assert!(parse_delete_frame(&reacted).is_none());
    }
}
